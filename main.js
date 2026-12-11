process.env.NODE_NO_WARNINGS = "1";

const crypto = require("crypto");
const fs = require("fs");
const path = require("path");
const readline = require("readline/promises");

const emitWarning = process.emitWarning;
process.emitWarning = function emitFilteredWarning(warning, ...args) {
  if (String(warning).includes("SQLite is an experimental feature")) {
    return;
  }

  return emitWarning.call(process, warning, ...args);
};

const { DatabaseSync } = require("node:sqlite");

const DEFAULT_DB_FILE = "replicante.sqlite";
const DEFAULT_REPLICATION_SOURCE_QUERY =
  "SELECT * FROM {{sourceEventType}} {{where}} SINCE {{since}} UNTIL {{until}} LIMIT MAX";
const DEFAULT_REPLICATION_HASH_QUERY =
  "SELECT hash FROM {{destinationEventType}} SINCE {{since}} UNTIL {{until}} LIMIT MAX";
const DEFAULT_CONFIG = {
  environment: "production",
  httpRejectUnauthorized: true,
  originAccount: "",
  destinationAccount: "",
  originQueryKey: "",
  destinationInsertKey: "",
  destinationQueryKey: "",
  timeWindowDaysAgo: "1",
  timeWindowRange: "every 20 minutes",
  insertBatchSize: 500,
  insertDelayMs: 100,
  queryMaxSourceEvents: 5000,
  queryMinimumWindowMs: 100,
  queryAbsoluteMinimumWindowMs: 1,
  freshnessGuardEnabled: true,
  freshnessGuardMaxAgeMinutes: 3,
  facetsEnabled: true,
  facetName: "metricFacet",
  facetFields: [
    { fieldName: "tags.name", templateKey: "tagsName" },
    { fieldName: "tags.sonda", templateKey: "tagsSonda" },
    { fieldName: "metricName", templateKey: "metricName" },
  ],
  facetDiscoveryQuery:
    "SELECT latest(tags.name) FROM Metric WHERE tags.cliente = 'EXAMPLE' FACET tags.name, tags.sonda, metricName LIMIT MAX SINCE 35 days ago",
  facetWhereTemplate:
    "{{where}} AND tags.name = '{{tagsName}}' AND tags.sonda = '{{tagsSonda}}' AND metricName = '{{metricName}}'",
  developmentPreviewEventsLimit: 3,
  replicationName: "metricas-ejemplo",
  replicationSourceEventType: "Metric",
  replicationDestinationEventType: "ReplicaMetric",
  replicationWhereClause: "WHERE tags.cliente='EXAMPLE'",
  replicationSourceQuery:
    "SELECT * FROM {{sourceEventType}} {{where}} SINCE {{since}} UNTIL {{until}} LIMIT MAX",
  replicationDestinationHashQuery:
    "SELECT hash FROM {{destinationEventType}} SINCE {{since}} UNTIL {{until}} LIMIT MAX",
};
const DB_CONSOLE_CONFIG_COLUMNS = new Set([
  "environment",
  "http_reject_unauthorized",
  "time_window_days_ago",
  "time_window_range",
  "insert_batch_size",
  "insert_delay_ms",
  "query_max_source_events",
  "query_minimum_window_ms",
  "query_absolute_minimum_window_ms",
  "freshness_guard_enabled",
  "freshness_guard_max_age_minutes",
  "facets_enabled",
  "facet_name",
  "facet_discovery_query",
  "facet_where_template",
  "development_preview_events_limit",
]);

const startedAtMs = Date.now();
const startedCpuUsage = process.cpuUsage();
const totals = {
  evaluated: 0,
  newEvents: 0,
  omitted: 0,
  sent: 0,
  destinationHashes: 0,
};
const pendingEvents = [];
const pendingCoveredQueries = [];
const pendingFacetCoverage = [];
const performanceState = {
  lastSentAtMs: startedAtMs,
  lastSentTotal: 0,
  lastCpuUsage: startedCpuUsage,
  latestSend: {
    "eventos enviados intervalo": 0,
    "segundos intervalo envio": 0,
    "eventos enviados/seg intervalo": 0,
    "cpu intervalo %": 0,
  },
};

let currentWindowLog = null;
let storage = null;
let config = null;
let facetValues = [];
let runtimeSeeded = false;

function resolveStoragePath(filePath) {
  if (filePath === ":memory:") {
    return filePath;
  }

  return path.isAbsolute(filePath) ? filePath : path.join(__dirname, filePath || DEFAULT_DB_FILE);
}

function nowIso() {
  return new Date().toISOString();
}

function boolToInt(value) {
  return value ? 1 : 0;
}

function intToBool(value) {
  return Number(value) === 1;
}

function parseIsoMs(value) {
  const parsed = Date.parse(value);
  return Number.isFinite(parsed) ? parsed : null;
}

function createStorage(options = {}) {
  const dbPath = resolveStoragePath(options.file);

  if (dbPath !== ":memory:") {
    fs.mkdirSync(path.dirname(dbPath), { recursive: true });
  }

  const db = new DatabaseSync(dbPath);

  db.exec(`
    PRAGMA journal_mode = WAL;
    PRAGMA synchronous = NORMAL;
    PRAGMA foreign_keys = ON;
    PRAGMA busy_timeout = 5000;

    CREATE TABLE IF NOT EXISTS runtime_config (
      id INTEGER PRIMARY KEY CHECK (id = 1),
      environment TEXT NOT NULL CHECK (environment IN ('production', 'development')),
      http_reject_unauthorized INTEGER NOT NULL CHECK (http_reject_unauthorized IN (0, 1)),
      time_window_days_ago TEXT NOT NULL,
      time_window_range TEXT NOT NULL,
      insert_batch_size INTEGER NOT NULL,
      insert_delay_ms INTEGER NOT NULL,
      query_max_source_events INTEGER NOT NULL,
      query_minimum_window_ms INTEGER NOT NULL,
      query_absolute_minimum_window_ms INTEGER NOT NULL,
      freshness_guard_enabled INTEGER NOT NULL CHECK (freshness_guard_enabled IN (0, 1)),
      freshness_guard_max_age_minutes INTEGER NOT NULL,
      facets_enabled INTEGER NOT NULL CHECK (facets_enabled IN (0, 1)),
      facet_name TEXT NOT NULL,
      facet_discovery_query TEXT NOT NULL,
      facet_where_template TEXT NOT NULL,
      development_preview_events_limit INTEGER NOT NULL,
      created_at TEXT NOT NULL,
      updated_at TEXT NOT NULL
    );

    CREATE TABLE IF NOT EXISTS new_relic_accounts (
      role TEXT PRIMARY KEY CHECK (role IN ('origin', 'destination')),
      account_id TEXT NOT NULL,
      updated_at TEXT NOT NULL
    );

    CREATE TABLE IF NOT EXISTS api_keys (
      name TEXT PRIMARY KEY CHECK (name IN ('origin_query', 'destination_query', 'destination_insert')),
      key_value TEXT NOT NULL,
      updated_at TEXT NOT NULL
    );

    CREATE TABLE IF NOT EXISTS replications (
      id INTEGER PRIMARY KEY,
      name TEXT NOT NULL UNIQUE,
      enabled INTEGER NOT NULL CHECK (enabled IN (0, 1)),
      source_event_type TEXT NOT NULL,
      destination_event_type TEXT NOT NULL,
      where_clause TEXT NOT NULL,
      source_query TEXT NOT NULL,
      destination_hash_query TEXT NOT NULL,
      created_at TEXT NOT NULL,
      updated_at TEXT NOT NULL
    );

    CREATE TABLE IF NOT EXISTS facet_fields (
      position INTEGER PRIMARY KEY,
      field_name TEXT NOT NULL UNIQUE,
      template_key TEXT NOT NULL UNIQUE,
      created_at TEXT NOT NULL
    );

    CREATE TABLE IF NOT EXISTS facets (
      key TEXT PRIMARY KEY,
      coverage_newest_ms INTEGER NOT NULL,
      coverage_start_ms INTEGER NOT NULL,
      discovered_at TEXT NOT NULL,
      updated_at TEXT NOT NULL,
      active INTEGER NOT NULL CHECK (active IN (0, 1)) DEFAULT 1
    );

    CREATE TABLE IF NOT EXISTS facet_values (
      facet_key TEXT NOT NULL,
      field_name TEXT NOT NULL,
      field_value TEXT NOT NULL,
      PRIMARY KEY (facet_key, field_name),
      FOREIGN KEY (facet_key) REFERENCES facets(key) ON DELETE CASCADE
    );

    CREATE INDEX IF NOT EXISTS idx_facets_active_updated
      ON facets(active, updated_at);

    CREATE TABLE IF NOT EXISTS covered_queries (
      query_hash TEXT PRIMARY KEY,
      created_at TEXT NOT NULL
    );

    CREATE TABLE IF NOT EXISTS app_state (
      key TEXT PRIMARY KEY,
      value TEXT NOT NULL,
      updated_at TEXT NOT NULL
    );
  `);

  function runTransaction(callback) {
    db.exec("BEGIN IMMEDIATE");

    try {
      const result = callback();
      db.exec("COMMIT");
      return result;
    } catch (error) {
      db.exec("ROLLBACK");
      throw error;
    }
  }

  function setState(key, value) {
    const updatedAt = nowIso();
    db.prepare(`
      INSERT INTO app_state(key, value, updated_at)
      VALUES (?, ?, ?)
      ON CONFLICT(key) DO UPDATE SET
        value = excluded.value,
        updated_at = excluded.updated_at
    `).run(key, String(value), updatedAt);
  }

  function markWrite() {
    setState("last_operational_write_at", nowIso());
  }

  function seedDefaults(defaults) {
    const hasConfig = db.prepare("SELECT 1 AS found FROM runtime_config WHERE id = 1").get();

    if (hasConfig) {
      return false;
    }

    const timestamp = nowIso();

    runTransaction(() => {
      db.prepare(`
        INSERT INTO runtime_config(
          id, environment, http_reject_unauthorized, time_window_days_ago,
          time_window_range, insert_batch_size, insert_delay_ms,
          query_max_source_events, query_minimum_window_ms,
          query_absolute_minimum_window_ms, freshness_guard_enabled,
          freshness_guard_max_age_minutes, facets_enabled, facet_name,
          facet_discovery_query, facet_where_template,
          development_preview_events_limit, created_at, updated_at
        )
        VALUES (1, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
      `).run(
        defaults.environment,
        boolToInt(defaults.httpRejectUnauthorized),
        String(defaults.timeWindowDaysAgo),
        defaults.timeWindowRange,
        defaults.insertBatchSize,
        defaults.insertDelayMs,
        defaults.queryMaxSourceEvents,
        defaults.queryMinimumWindowMs,
        defaults.queryAbsoluteMinimumWindowMs,
        boolToInt(defaults.freshnessGuardEnabled),
        defaults.freshnessGuardMaxAgeMinutes,
        boolToInt(defaults.facetsEnabled),
        defaults.facetName,
        defaults.facetDiscoveryQuery,
        defaults.facetWhereTemplate,
        defaults.developmentPreviewEventsLimit,
        timestamp,
        timestamp
      );

      db.prepare("INSERT INTO new_relic_accounts(role, account_id, updated_at) VALUES (?, ?, ?)")
        .run("origin", defaults.originAccount, timestamp);
      db.prepare("INSERT INTO new_relic_accounts(role, account_id, updated_at) VALUES (?, ?, ?)")
        .run("destination", defaults.destinationAccount, timestamp);
      db.prepare("INSERT INTO api_keys(name, key_value, updated_at) VALUES (?, ?, ?)")
        .run("origin_query", defaults.originQueryKey, timestamp);
      db.prepare("INSERT INTO api_keys(name, key_value, updated_at) VALUES (?, ?, ?)")
        .run("destination_query", defaults.destinationQueryKey, timestamp);
      db.prepare("INSERT INTO api_keys(name, key_value, updated_at) VALUES (?, ?, ?)")
        .run("destination_insert", defaults.destinationInsertKey, timestamp);

      const insertField = db.prepare(`
        INSERT INTO facet_fields(position, field_name, template_key, created_at)
        VALUES (?, ?, ?, ?)
      `);
      defaults.facetFields.forEach((field, index) => {
        insertField.run(index + 1, field.fieldName, field.templateKey, timestamp);
      });

      db.prepare(`
        INSERT INTO replications(
          id, name, enabled, source_event_type, destination_event_type,
          where_clause, source_query, destination_hash_query, created_at, updated_at
        )
        VALUES (1, ?, 1, ?, ?, ?, ?, ?, ?, ?)
      `).run(
        defaults.replicationName,
        defaults.replicationSourceEventType,
        defaults.replicationDestinationEventType,
        defaults.replicationWhereClause,
        defaults.replicationSourceQuery || DEFAULT_REPLICATION_SOURCE_QUERY,
        defaults.replicationDestinationHashQuery || DEFAULT_REPLICATION_HASH_QUERY,
        timestamp,
        timestamp
      );
    });

    return true;
  }

  function getRuntimeConfig() {
    const row = db.prepare("SELECT * FROM runtime_config WHERE id = 1").get();

    if (!row) {
      throw new Error("No existe runtime_config. Ejecuta el bootstrap de la base primero.");
    }

    const accounts = Object.fromEntries(
      db.prepare("SELECT role, account_id FROM new_relic_accounts").all()
        .map((account) => [account.role, account.account_id])
    );
    const keys = Object.fromEntries(
      db.prepare("SELECT name, key_value FROM api_keys").all()
        .map((apiKey) => [apiKey.name, apiKey.key_value])
    );
    const facetFields = db.prepare(`
      SELECT position, field_name, template_key
      FROM facet_fields
      ORDER BY position
    `).all().map((field) => ({
      position: Number(field.position),
      fieldName: field.field_name,
      templateKey: field.template_key,
    }));
    const replications = db.prepare(`
      SELECT *
      FROM replications
      WHERE enabled = 1
      ORDER BY id
    `).all();

    return {
      environment: row.environment,
      httpRejectUnauthorized: intToBool(row.http_reject_unauthorized),
      timeWindowDaysAgo: row.time_window_days_ago,
      timeWindowRange: row.time_window_range,
      insertBatchSize: Number(row.insert_batch_size),
      insertDelayMs: Number(row.insert_delay_ms),
      queryMaxSourceEvents: Number(row.query_max_source_events),
      queryMinimumWindowMs: Number(row.query_minimum_window_ms),
      queryAbsoluteMinimumWindowMs: Number(row.query_absolute_minimum_window_ms),
      freshnessGuardEnabled: intToBool(row.freshness_guard_enabled),
      freshnessGuardMaxAgeMinutes: Number(row.freshness_guard_max_age_minutes),
      facetsEnabled: intToBool(row.facets_enabled),
      facetName: row.facet_name,
      facetDiscoveryQuery: row.facet_discovery_query,
      facetWhereTemplate: row.facet_where_template,
      developmentPreviewEventsLimit: Number(row.development_preview_events_limit),
      originAccount: accounts.origin,
      destinationAccount: accounts.destination,
      originQueryKey: keys.origin_query,
      destinationQueryKey: keys.destination_query,
      destinationInsertKey: keys.destination_insert,
      facetFields,
      replications: replications.map((replication) => ({
        id: Number(replication.id),
        name: replication.name,
        sourceEventType: replication.source_event_type,
        destinationEventType: replication.destination_event_type,
        where: replication.where_clause,
        sourceQuery: replication.source_query,
        destinationHashQuery: replication.destination_hash_query,
      })),
    };
  }

  function getFreshState(maxAgeMs) {
    const state = db.prepare("SELECT value FROM app_state WHERE key = ?").get("last_operational_write_at");
    const stateMs = parseIsoMs(state?.value);
    const updatedAtMs = stateMs || parseIsoMs(db.prepare("SELECT MAX(updated_at) AS updated_at FROM facets").get()?.updated_at);

    if (!updatedAtMs) {
      return null;
    }

    const ageMs = Date.now() - updatedAtMs;

    if (ageMs < 0 || ageMs >= maxAgeMs) {
      return null;
    }

    return {
      file: path.basename(dbPath),
      updatedAtMs,
      ageMs,
    };
  }

  function getActiveFacets() {
    const rows = db.prepare(`
      SELECT key, coverage_newest_ms, coverage_start_ms
      FROM facets
      WHERE active = 1
      ORDER BY key
    `).all();
    const valueStmt = db.prepare(`
      SELECT field_name, field_value
      FROM facet_values
      WHERE facet_key = ?
      ORDER BY field_name
    `);

    return rows.map((row) => ({
      key: row.key,
      fields: Object.fromEntries(
        valueStmt.all(row.key).map((value) => [value.field_name, value.field_value])
      ),
      coverage: {
        newestTs: Number(row.coverage_newest_ms),
        startTs: Number(row.coverage_start_ms),
      },
    }));
  }

  function upsertFacets(values, options = {}) {
    const startTs = Number(options.startTs);

    if (!Number.isFinite(startTs)) {
      throw new Error("startTs debe ser un numero valido para guardar facets.");
    }

    const resetCoverage = options.resetCoverage === true;
    const timestamp = nowIso();
    const existingStmt = db.prepare(`
      SELECT coverage_newest_ms, coverage_start_ms
      FROM facets
      WHERE key = ?
    `);
    const upsertFacetStmt = db.prepare(`
      INSERT INTO facets(key, coverage_newest_ms, coverage_start_ms, discovered_at, updated_at, active)
      VALUES (?, ?, ?, ?, ?, 1)
      ON CONFLICT(key) DO UPDATE SET
        coverage_newest_ms = excluded.coverage_newest_ms,
        coverage_start_ms = excluded.coverage_start_ms,
        updated_at = excluded.updated_at,
        active = 1
    `);
    const deleteValuesStmt = db.prepare("DELETE FROM facet_values WHERE facet_key = ?");
    const insertValueStmt = db.prepare(`
      INSERT INTO facet_values(facet_key, field_name, field_value)
      VALUES (?, ?, ?)
    `);

    runTransaction(() => {
      db.exec("UPDATE facets SET active = 0");

      for (const value of values) {
        const existing = existingStmt.get(value.key);
        const incomingNewestTs = Number(value.coverage?.newestTs);
        const incomingStartTs = Number(value.coverage?.startTs);
        const newestTs = resetCoverage
          ? startTs
          : Number(existing?.coverage_newest_ms ?? incomingNewestTs ?? startTs);
        const coverageStartTs = resetCoverage
          ? startTs
          : Number(existing?.coverage_start_ms ?? incomingStartTs ?? startTs);

        upsertFacetStmt.run(
          value.key,
          Number.isFinite(newestTs) ? newestTs : startTs,
          Number.isFinite(coverageStartTs) ? coverageStartTs : startTs,
          timestamp,
          timestamp
        );
        deleteValuesStmt.run(value.key);

        for (const [fieldName, fieldValue] of Object.entries(value.fields || {})) {
          insertValueStmt.run(value.key, fieldName, String(fieldValue));
        }
      }

      markWrite();
    });
  }

  function setFacetCoverage(facetKey, newestTs, startTs) {
    db.prepare(`
      UPDATE facets
      SET coverage_newest_ms = ?,
          coverage_start_ms = ?,
          updated_at = ?,
          active = 1
      WHERE key = ?
    `).run(newestTs, startTs, nowIso(), facetKey);
    markWrite();
  }

  function isQueryCovered(queryHash) {
    return Boolean(db.prepare("SELECT 1 AS found FROM covered_queries WHERE query_hash = ?").get(queryHash));
  }

  function markQueryCovered(queryHash) {
    db.prepare(`
      INSERT INTO covered_queries(query_hash, created_at)
      VALUES (?, ?)
      ON CONFLICT(query_hash) DO NOTHING
    `).run(queryHash, nowIso());
    markWrite();
  }

  function listTables() {
    return db.prepare(`
      SELECT name
      FROM sqlite_schema
      WHERE type = 'table' AND name NOT LIKE 'sqlite_%'
      ORDER BY name
    `).all().map((row) => row.name);
  }

  function selectAll(sql, params = []) {
    return db.prepare(sql).all(...params);
  }

  function runSql(sql, params = []) {
    return db.prepare(sql).run(...params);
  }

  function close() {
    db.close();
  }

  return {
    dbPath,
    close,
    getActiveFacets,
    getFreshState,
    getRuntimeConfig,
    isQueryCovered,
    listTables,
    markQueryCovered,
    runSql,
    seedDefaults,
    selectAll,
    setFacetCoverage,
    touchOperationalState: markWrite,
    upsertFacets,
  };
}

function parseArgs(argv) {
  const options = {
    checkLocal: false,
    dbConsole: false,
    dbConsoleArgs: [],
    discoverFacets: false,
    resetCoverage: false,
    dbFile: DEFAULT_DB_FILE,
  };

  for (let i = 0; i < argv.length; i++) {
    const arg = argv[i];

    if (arg === "--db-console") {
      options.dbConsole = true;
      options.dbConsoleArgs = argv.slice(i + 1);
      break;
    }

    if (arg === "--check-local") {
      options.checkLocal = true;
      continue;
    }

    if (arg === "--discover-facets") {
      options.discoverFacets = true;
      continue;
    }

    if (arg === "--reset-coverage") {
      options.resetCoverage = true;
      continue;
    }

    if (arg === "--db") {
      options.dbFile = argv[++i] || DEFAULT_DB_FILE;
      continue;
    }

    if (arg.startsWith("--db=")) {
      options.dbFile = arg.slice("--db=".length) || DEFAULT_DB_FILE;
      continue;
    }

    if (!arg.startsWith("--")) {
      options.dbFile = path.resolve(arg);
    }
  }

  return options;
}

const CLI_OPTIONS = parseArgs(process.argv.slice(2));

function parseDbConsoleArgs(argv) {
  const options = { dbFile: CLI_OPTIONS.dbFile, command: [] };

  for (let i = 0; i < argv.length; i++) {
    const arg = argv[i];

    if (arg === "--db") {
      options.dbFile = argv[++i] || DEFAULT_DB_FILE;
      continue;
    }

    if (arg.startsWith("--db=")) {
      options.dbFile = arg.slice("--db=".length) || DEFAULT_DB_FILE;
      continue;
    }

    options.command.push(arg);
  }

  return options;
}

function printJson(data) {
  console.log(JSON.stringify(data, null, 2));
}

function printDbConsoleHelp() {
  console.log(`
Uso:
  node main.js --db-console init
  node main.js --db-console status
  node main.js --db-console tables
  node main.js --db-console config
  node main.js --db-console config set <columna> <valor>
  node main.js --db-console account set <origin|destination> <account_id>
  node main.js --db-console key set <origin_query|destination_query|destination_insert> <valor>
  node main.js --db-console facet-fields
  node main.js --db-console facets [limite]
  node main.js --db-console replications
  node main.js --db-console checkpoint
  node main.js --db-console sql <SQL>

Tambien acepta --db:
  node main.js --db otra.sqlite --db-console status
  node main.js --db-console --db otra.sqlite status
`.trim());
}

function requireConsoleArg(value, name) {
  if (value === undefined || value === "") {
    throw new Error(`Falta argumento: ${name}`);
  }

  return value;
}

function parseConsoleScalar(value) {
  if (value === "true") return 1;
  if (value === "false") return 0;
  if (/^-?\d+$/.test(value)) return Number(value);
  return value;
}

function runConsoleSql(consoleStorage, sql) {
  const trimmed = sql.trim();
  const showTablesMatch = trimmed.match(/^show\s+tables\s*;?$/i);
  const describeMatch = trimmed.match(/^(describe|desc)\s+([a-zA-Z_][a-zA-Z0-9_]*)\s*;?$/i);

  if (showTablesMatch) {
    return consoleStorage.selectAll(`
      SELECT name
      FROM sqlite_schema
      WHERE type = 'table' AND name NOT LIKE 'sqlite_%'
      ORDER BY name
    `);
  }

  if (describeMatch) {
    return consoleStorage.selectAll(`PRAGMA table_info(${describeMatch[2]})`);
  }

  if (/^\s*(select|pragma)\b/i.test(trimmed)) {
    return consoleStorage.selectAll(trimmed);
  }

  const result = consoleStorage.runSql(trimmed);
  return {
    changes: result.changes,
    lastInsertRowid: result.lastInsertRowid?.toString?.(),
  };
}

function runDbConsole(argv) {
  const options = parseDbConsoleArgs(argv);
  const [command, subcommand, ...args] = options.command;

  if (!command || command === "help" || command === "--help") {
    printDbConsoleHelp();
    return;
  }

  const consoleStorage = createStorage({ file: options.dbFile });

  try {
    const seeded = consoleStorage.seedDefaults(DEFAULT_CONFIG);

    if (command === "init") {
      printJson({
        estado: seeded ? "sqlite inicializado" : "sqlite ya inicializado",
        storage: path.basename(consoleStorage.dbPath),
      });
      return;
    }

    if (command === "status") {
      const runtimeConfig = consoleStorage.getRuntimeConfig();
      printJson({
        storage: path.basename(consoleStorage.dbPath),
        tables: consoleStorage.listTables(),
        environment: runtimeConfig.environment,
        facetsEnabled: runtimeConfig.facetsEnabled,
        facetFields: runtimeConfig.facetFields,
        replications: runtimeConfig.replications.length,
        activeFacets: consoleStorage.getActiveFacets().length,
      });
      return;
    }

    if (command === "tables") {
      printJson(consoleStorage.listTables());
      return;
    }

    if (command === "config" && !subcommand) {
      printJson(consoleStorage.selectAll("SELECT * FROM runtime_config WHERE id = 1"));
      return;
    }

    if (command === "config" && subcommand === "set") {
      const column = requireConsoleArg(args[0], "columna");
      const value = parseConsoleScalar(requireConsoleArg(args.slice(1).join(" "), "valor"));

      if (!DB_CONSOLE_CONFIG_COLUMNS.has(column)) {
        throw new Error(`Columna no editable: ${column}`);
      }

      consoleStorage.runSql(`UPDATE runtime_config SET ${column} = ?, updated_at = datetime('now') WHERE id = 1`, [value]);
      printJson({ estado: "config actualizada", column, value });
      return;
    }

    if (command === "account" && subcommand === "set") {
      const role = requireConsoleArg(args[0], "role");
      const accountId = requireConsoleArg(args[1], "account_id");
      consoleStorage.runSql("UPDATE new_relic_accounts SET account_id = ?, updated_at = datetime('now') WHERE role = ?", [accountId, role]);
      printJson({ estado: "account actualizada", role, accountId });
      return;
    }

    if (command === "key" && subcommand === "set") {
      const name = requireConsoleArg(args[0], "name");
      const value = requireConsoleArg(args.slice(1).join(" "), "valor");
      consoleStorage.runSql("UPDATE api_keys SET key_value = ?, updated_at = datetime('now') WHERE name = ?", [value, name]);
      printJson({ estado: "api key actualizada", name });
      return;
    }

    if (command === "facet-fields") {
      printJson(consoleStorage.selectAll("SELECT * FROM facet_fields ORDER BY position"));
      return;
    }

    if (command === "facets") {
      const limit = Number(subcommand || 20);
      printJson(consoleStorage.selectAll(`
        SELECT key, coverage_newest_ms, coverage_start_ms, active, updated_at
        FROM facets
        ORDER BY updated_at DESC
        LIMIT ?
      `, [Number.isFinite(limit) ? limit : 20]));
      return;
    }

    if (command === "replications") {
      printJson(consoleStorage.selectAll("SELECT * FROM replications ORDER BY id"));
      return;
    }

    if (command === "checkpoint") {
      printJson(consoleStorage.selectAll("PRAGMA wal_checkpoint(TRUNCATE)"));
      return;
    }

    if (command === "sql") {
      const sql = [subcommand, ...args].filter(Boolean).join(" ");

      if (!sql.trim()) {
        throw new Error("Falta SQL.");
      }

      printJson(runConsoleSql(consoleStorage, sql));
      return;
    }

    throw new Error(`Comando no reconocido: ${command}`);
  } finally {
    consoleStorage.close();
  }
}

function validateConfig(value) {
  const requiredFields = [
    "environment",
    "originAccount",
    "destinationAccount",
    "originQueryKey",
    "destinationQueryKey",
    "destinationInsertKey",
    "timeWindowDaysAgo",
    "timeWindowRange",
    "facetDiscoveryQuery",
    "facetWhereTemplate",
  ];

  for (const field of requiredFields) {
    if (value[field] === undefined || value[field] === null || String(value[field]).trim() === "") {
      throw new Error(`Falta configuracion SQLite requerida: ${field}`);
    }
  }

  if (!["production", "development"].includes(value.environment)) {
    throw new Error("runtime_config.environment debe ser 'production' o 'development'.");
  }

  if (!Array.isArray(value.replications) || value.replications.length === 0) {
    throw new Error("Debe existir al menos una fila enabled=1 en replications.");
  }

  if (value.facetsEnabled && (!Array.isArray(value.facetFields) || value.facetFields.length === 0)) {
    throw new Error("facets_enabled=1 requiere filas en facet_fields.");
  }

  parseWindowExpression(value.timeWindowRange);
  parseLookbackExpression(value.timeWindowDaysAgo);
}

function bootstrapRuntime() {
  storage = createStorage({ file: CLI_OPTIONS.dbFile });
  const seeded = storage.seedDefaults(DEFAULT_CONFIG);
  runtimeSeeded = seeded;
  config = storage.getRuntimeConfig();
  validateConfig(config);

  if (config.httpRejectUnauthorized === false) {
    process.env.NODE_TLS_REJECT_UNAUTHORIZED = "0";
  }

  if (config.facetsEnabled) {
    facetValues = storage.getActiveFacets();
  }

  if (seeded) {
    logObject({
      estado: "sqlite inicializado",
      storage: path.basename(storage.dbPath),
      detalle: "schema y configuracion base creados",
    });
  }
}

function getUrls() {
  return {
    origin: `https://insights-api.newrelic.com/v1/accounts/${config.originAccount}/query?nrql=`,
    destination: `https://insights-api.newrelic.com/v1/accounts/${config.destinationAccount}/query?nrql=`,
    insert: `https://insights-collector.newrelic.com/v1/accounts/${config.destinationAccount}/events`,
  };
}

function generateSHA256Hash(obj) {
  const sortedKeys = Object.keys(obj).sort();
  const concatenated = sortedKeys.map((key) => key + obj[key]).join("");
  return crypto.createHash("sha256").update(concatenated).digest("hex");
}

function generateSHA256String(value) {
  return crypto.createHash("sha256").update(value).digest("hex");
}

function shouldExitByFreshnessGuard() {
  if (runtimeSeeded || !config.freshnessGuardEnabled || CLI_OPTIONS.discoverFacets || CLI_OPTIONS.resetCoverage) {
    return false;
  }

  const maxAgeMs = Number(config.freshnessGuardMaxAgeMinutes) * 60 * 1000;

  if (!Number.isFinite(maxAgeMs) || maxAgeMs <= 0) {
    return false;
  }

  const freshCache = storage.getFreshState(maxAgeMs);

  if (!freshCache) {
    return false;
  }

  console.clear();
  console.log(JSON.stringify({
    estado: "instancia cerrada",
    motivo: "sqlite actualizado recientemente",
    "ventana freshness minutos": config.freshnessGuardMaxAgeMinutes,
    storage: freshCache.file,
    "actualizado en": new Date(freshCache.updatedAtMs).toISOString(),
    "edad minutos": Number((freshCache.ageMs / 60000).toFixed(2)),
  }, null, 2));

  return true;
}

function escapeNrqlString(value) {
  return String(value).replace(/\\/g, "\\\\").replace(/'/g, "\\'");
}

function buildFacetKey(fields) {
  return config.facetFields.map((field) => `${field.fieldName}=${fields[field.fieldName] ?? ""}`).join("|");
}

function extractFacetValues(result) {
  const values = [];
  const seen = new Set();
  const rows = [
    ...(Array.isArray(result?.facets) ? result.facets : []),
    ...(Array.isArray(result?.results) ? result.results : []),
  ];

  for (const row of rows) {
    const rawFacet = row?.name ?? row?.facet ?? row?.facets ?? row?.members;
    const facetParts = Array.isArray(rawFacet) ? rawFacet : [rawFacet];

    if (facetParts.some((part) => part === null || part === undefined)) {
      continue;
    }

    const fields = {};

    for (let i = 0; i < config.facetFields.length; i++) {
      fields[config.facetFields[i].fieldName] = String(facetParts[i] ?? "");
    }

    const key = buildFacetKey(fields);

    if (seen.has(key)) {
      continue;
    }

    seen.add(key);
    values.push({
      key,
      fields,
      coverage: null,
    });
  }

  return values.sort((a, b) => a.key.localeCompare(b.key));
}

function normalizeFacetValue(value) {
  const fields = value?.fields && typeof value.fields === "object" ? value.fields : {};
  const key = value?.key || buildFacetKey(fields);

  return {
    key,
    fields,
    coverage: value?.coverage || null,
  };
}

function getFacetKey(facetValue) {
  return typeof facetValue === "string" ? facetValue : facetValue?.key || buildFacetKey(facetValue?.fields || {});
}

function getFacetTemplateValues(facetValue) {
  const fields = facetValue.fields || {};
  const values = {
    facetName: config.facetName,
    facetKey: getFacetKey(facetValue),
    facetValue: getFacetKey(facetValue),
  };

  for (const field of config.facetFields) {
    values[field.templateKey] = escapeNrqlString(fields[field.fieldName] ?? "");
  }

  return values;
}

function parseFacetCoverage(value, fallbackStartTs) {
  const newestTs = Number(value?.newestTs);
  const startTs = Number(value?.startTs);

  return {
    newestTs: Number.isFinite(newestTs) ? newestTs : fallbackStartTs,
    startTs: Number.isFinite(startTs) ? startTs : fallbackStartTs,
  };
}

function setFacetCoverage(facetValue, newestTs, startTs) {
  if (!config.facetsEnabled || CLI_OPTIONS.checkLocal) return;

  const facetKey = getFacetKey(facetValue);
  const item = facetValues.find((value) => getFacetKey(value) === facetKey);

  if (item) {
    item.coverage = { newestTs, startTs };
  }

  storage.setFacetCoverage(facetKey, newestTs, startTs);
}

function chunkArray(array, size) {
  const result = [];

  for (let i = 0; i < array.length; i += size) {
    result.push(array.slice(i, i + size));
  }

  return result;
}

function renderTemplate(template, values) {
  return template.replace(/\{\{(\w+)\}\}/g, (_, key) => {
    if (values[key] === undefined || values[key] === null) {
      throw new Error(`Falta valor para plantilla: ${key}`);
    }

    return values[key];
  });
}

async function readJsonResponse(response) {
  const text = await response.text();

  if (!text) {
    return null;
  }

  try {
    return JSON.parse(text);
  } catch {
    return text;
  }
}

async function queryNRQL(url, key, query) {
  const encodedQuery = encodeURIComponent(query);

  try {
    const response = await fetch(`${url}${encodedQuery}`, {
      method: "GET",
      headers: {
        Accept: "application/json",
        "X-Query-Key": key,
      },
    });
    const data = await readJsonResponse(response);

    if (!response.ok) {
      console.error("Error en queryNRQL:", data || response.statusText);
      return null;
    }

    return data;
  } catch (err) {
    console.error("Error en queryNRQL:", err.message);
    return null;
  }
}

function parseWindowExpression(expression) {
  const match = String(expression).trim().match(/^every\s+(\d+)\s+(minute|minutes|hour|hours|day|days)$/i);

  if (!match) {
    throw new Error("time_window_range debe usar formato 'every N minutes', 'every N hours' o 'every N days'.");
  }

  const amount = Number(match[1]);
  const unit = match[2].toLowerCase();

  if (!Number.isInteger(amount) || amount <= 0) {
    throw new Error("time_window_range debe tener un entero mayor a 0.");
  }

  if (unit.startsWith("minute")) return amount * 60 * 1000;
  if (unit.startsWith("hour")) return amount * 60 * 60 * 1000;
  return amount * 24 * 60 * 60 * 1000;
}

function parseLookbackExpression(value) {
  const stringValue = String(value).trim();

  if (/^\d+$/.test(stringValue)) {
    return {
      amount: Number(stringValue),
      unit: "days",
    };
  }

  const match = stringValue.match(/^(\d+)\s+(minute|minutes|hour|hours|day|days)\s+ago$/i);

  if (!match) {
    throw new Error("time_window_days_ago debe ser numero o expresion como '30 days ago'.");
  }

  return {
    amount: Number(match[1]),
    unit: match[2].toLowerCase(),
  };
}

function getStartTimestamp(lookback) {
  const { amount, unit } = parseLookbackExpression(lookback);
  const date = new Date();

  if (unit.startsWith("minute")) {
    date.setUTCSeconds(0, 0);
    date.setUTCMinutes(date.getUTCMinutes() - amount);
    return date.getTime();
  }

  if (unit.startsWith("hour")) {
    date.setUTCMinutes(0, 0, 0);
    date.setUTCHours(date.getUTCHours() - amount);
    return date.getTime();
  }

  date.setUTCHours(0, 0, 0, 0);
  date.setUTCDate(date.getUTCDate() - amount);
  return date.getTime();
}

function getEndTimestamp() {
  const date = new Date();
  date.setUTCSeconds(0, 0);
  return date.getTime();
}

function getConfiguredWindows() {
  const stepMs = parseWindowExpression(config.timeWindowRange);
  const startTs = getStartTimestamp(config.timeWindowDaysAgo);
  const endTs = getEndTimestamp();
  return getWindowsFromRange(startTs, endTs, stepMs);
}

function getWindowsFromRange(startTs, endTs, stepMs) {
  const windows = [];

  for (let sinceTs = startTs; sinceTs < endTs; sinceTs += stepMs) {
    const untilTs = Math.min(sinceTs + stepMs, endTs);
    windows.push({
      sinceTs,
      untilTs,
      useNow: false,
    });
  }

  return windows;
}

function formatTimestampForQuery(timestampMs, useNow) {
  return useNow ? "now" : timestampMs;
}

function formatWindow(sinceTs, untilTs, useNow) {
  return `${new Date(sinceTs).toISOString()} -> ${useNow ? "now" : new Date(untilTs).toISOString()}`;
}

function formatDuration(sinceTs, untilTs) {
  const totalSeconds = Math.max(0, Math.round((untilTs - sinceTs) / 1000));
  const minutes = Math.floor(totalSeconds / 60);
  const seconds = totalSeconds % 60;
  return `${minutes}m ${seconds}s`;
}

function bytesToMb(bytes) {
  return Number((bytes / 1024 / 1024).toFixed(2));
}

function cpuUsageToMs(usage) {
  return Number(((usage.user + usage.system) / 1000).toFixed(2));
}

function getCpuPercent(usage, elapsedMs) {
  if (!Number.isFinite(elapsedMs) || elapsedMs <= 0) {
    return 0;
  }

  return Number((((usage.user + usage.system) / 1000 / elapsedMs) * 100).toFixed(2));
}

function markSentPerformance() {
  const nowMs = Date.now();
  const intervalMs = Math.max(nowMs - performanceState.lastSentAtMs, 1);
  const sentDelta = Math.max(0, totals.sent - performanceState.lastSentTotal);
  const cpuDelta = process.cpuUsage(performanceState.lastCpuUsage);

  performanceState.latestSend = {
    "eventos enviados intervalo": sentDelta,
    "segundos intervalo envio": Number((intervalMs / 1000).toFixed(3)),
    "eventos enviados/seg intervalo": Number((sentDelta / (intervalMs / 1000)).toFixed(2)),
    "cpu intervalo %": getCpuPercent(cpuDelta, intervalMs),
  };
  performanceState.lastSentAtMs = nowMs;
  performanceState.lastSentTotal = totals.sent;
  performanceState.lastCpuUsage = process.cpuUsage();
}

function getWindowLog(sinceTs, untilTs, useNow) {
  return {
    "since (ms)": sinceTs,
    "until (ms)": untilTs,
    since: new Date(sinceTs).toISOString(),
    until: useNow ? "now" : new Date(untilTs).toISOString(),
    "ventana evaluada": formatDuration(sinceTs, untilTs),
  };
}

function getRuntimeMetrics() {
  const elapsedMs = Date.now() - startedAtMs;
  const elapsedSeconds = Math.max(elapsedMs / 1000, 0.001);
  const memory = process.memoryUsage();
  const cpuTotal = process.cpuUsage(startedCpuUsage);

  return {
    "tiempo transcurrido": formatDuration(0, elapsedMs),
    "eventos enviados/seg total": Number((totals.sent / elapsedSeconds).toFixed(2)),
    ...performanceState.latestSend,
    "cpu total ms": cpuUsageToMs(cpuTotal),
    "cpu total %": getCpuPercent(cpuTotal, elapsedMs),
    "memoria rss mb": bytesToMb(memory.rss),
    "memoria heap usado mb": bytesToMb(memory.heapUsed),
    "memoria heap total mb": bytesToMb(memory.heapTotal),
    "memoria externa mb": bytesToMb(memory.external),
  };
}

function logObject(data) {
  console.clear();
  console.log(JSON.stringify({ ...data, ...getRuntimeMetrics() }, null, 2));
}

function logTotals() {
  logObject({
    ...(currentWindowLog || {}),
    "total eventos evaluados": totals.evaluated,
    "total eventos nuevos": totals.newEvents,
    "total eventos omitidos": totals.omitted,
    "total eventos enviados": totals.sent,
    "hashes encontrados destino": totals.destinationHashes,
    "eventos pendientes envio": pendingEvents.length,
  });
}

async function postToNewRelic(events, insertKey) {
  if (events.length === 0) return 0;

  const urls = getUrls();
  const batches = chunkArray(events, config.insertBatchSize);
  let sentCount = 0;

  for (let i = 0; i < batches.length; i++) {
    try {
      const response = await fetch(urls.insert, {
        method: "POST",
        headers: {
          "Content-Type": "application/json",
          "X-Insert-Key": insertKey,
        },
        body: JSON.stringify(batches[i]),
      });
      const data = await readJsonResponse(response);

      if (response.status === 200 || response.status === 202) {
        totals.sent += batches[i].length;
        sentCount += batches[i].length;
        markSentPerformance();
        logTotals();
      } else {
        console.error(`Error en el lote ${i + 1} - Status: ${response.status}, Data:`, data);
      }

      await delay(config.insertDelayMs);
    } catch (error) {
      console.error(`Error al enviar lote ${i + 1}:`, error.message);
    }
  }

  return sentCount;
}

async function flushPendingEvents(insertKey, force = false) {
  while (pendingEvents.length >= config.insertBatchSize || (force && pendingEvents.length > 0)) {
    const batch = pendingEvents.splice(0, Math.min(config.insertBatchSize, pendingEvents.length));
    const sentCount = await postToNewRelic(batch, insertKey);
    consumePendingCoveredQueries(sentCount);
    consumePendingFacetCoverage(sentCount);

    if (sentCount < batch.length) {
      pendingEvents.unshift(...batch.slice(sentCount));
      break;
    }
  }
}

const delay = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

function trackPendingCoveredQuery(queryHash, eventsCount) {
  pendingCoveredQueries.push({
    queryHash,
    remaining: eventsCount,
  });
}

function trackPendingFacetCoverage(facetValue, coveredUntilTs, coverageStartTs, eventsCount) {
  if (!config.facetsEnabled || CLI_OPTIONS.checkLocal) return;

  pendingFacetCoverage.push({
    facetValue,
    coveredUntilTs,
    coverageStartTs,
    remaining: eventsCount,
  });
}

function untrackPendingCoveredQuery(queryHash) {
  for (let i = pendingCoveredQueries.length - 1; i >= 0; i--) {
    if (pendingCoveredQueries[i].queryHash === queryHash) {
      pendingCoveredQueries.splice(i, 1);
      return;
    }
  }
}

function untrackPendingFacetCoverage(facetValue, coveredUntilTs) {
  for (let i = pendingFacetCoverage.length - 1; i >= 0; i--) {
    const current = pendingFacetCoverage[i];

    if (current.facetValue === facetValue && current.coveredUntilTs === coveredUntilTs) {
      pendingFacetCoverage.splice(i, 1);
      return;
    }
  }
}

function consumePendingCoveredQueries(sentCount) {
  let remainingSent = sentCount;

  while (remainingSent > 0 && pendingCoveredQueries.length > 0) {
    const current = pendingCoveredQueries[0];
    const consumed = Math.min(current.remaining, remainingSent);
    current.remaining -= consumed;
    remainingSent -= consumed;

    if (current.remaining === 0) {
      storage.markQueryCovered(current.queryHash);
      pendingCoveredQueries.shift();
    }
  }
}

function consumePendingFacetCoverage(sentCount) {
  let remainingSent = sentCount;

  while (remainingSent > 0 && pendingFacetCoverage.length > 0) {
    const current = pendingFacetCoverage[0];
    const consumed = Math.min(current.remaining, remainingSent);
    current.remaining -= consumed;
    remainingSent -= consumed;

    if (current.remaining === 0) {
      setFacetCoverage(current.facetValue, current.coveredUntilTs, current.coverageStartTs);
      pendingFacetCoverage.shift();
    }
  }
}

async function shouldSendEvents(events, metadata) {
  if (config.environment === "production") {
    return true;
  }

  logObject({
    modo: "development",
    ventana: metadata.windowLabel,
    origen: metadata.sourceEventType,
    destino: metadata.destEventType,
    "eventos nuevos a enviar": events.length,
    "muestra eventos": Math.min(config.developmentPreviewEventsLimit, events.length),
  });
  console.dir(events.slice(0, config.developmentPreviewEventsLimit), { depth: 6, colors: true });

  if (!process.stdin.isTTY || !process.stdout.isTTY) {
    console.warn("No hay terminal interactiva. En development no se enviaran datos.");
    return false;
  }

  const rl = readline.createInterface({
    input: process.stdin,
    output: process.stdout,
  });

  try {
    const answer = await rl.question("Enviar estos eventos a New Relic? Escribe 'yes' para confirmar: ");
    return answer.trim().toLowerCase() === "yes";
  } finally {
    rl.close();
  }
}

function getFacetWindowLog(facetContext, untilTs) {
  if (!facetContext) {
    return {};
  }

  const coveredMs = Math.max(0, untilTs - facetContext.coverageStartTs);

  return {
    [config.facetName]: facetContext.facetKey,
    "facet cobertura inicio (ms)": facetContext.coverageStartTs,
    "facet cobertura inicio": new Date(facetContext.coverageStartTs).toISOString(),
    "facet cobertura hasta (ms)": untilTs,
    "facet cobertura hasta": new Date(untilTs).toISOString(),
    "facet cobertura ms": coveredMs,
    "facet cobertura duracion": formatDuration(facetContext.coverageStartTs, untilTs),
  };
}

async function processWindow(replication, context, sinceTs, untilTs, useNow, facetContext = null) {
  const formattedSince = sinceTs;
  const formattedUntil = formatTimestampForQuery(untilTs, useNow);
  const windowLabel = formatWindow(sinceTs, untilTs, useNow);
  const templateValues = {
    ...replication,
    where: replication.where || "",
    since: formattedSince,
    until: formattedUntil,
    sourceEventType: context.sourceEventType,
    destinationEventType: context.destEventType,
    facetName: config.facetName,
    facetValue: facetContext?.facetValue || "",
  };
  const urls = getUrls();
  const nrqlOrigin = renderTemplate(context.sourceQueryTemplate, templateValues);
  const originQueryHash = generateSHA256String(nrqlOrigin);

  if (!config.facetsEnabled && storage.isQueryCovered(originQueryHash) && !CLI_OPTIONS.checkLocal) {
    return;
  }

  const resultOrigin = await queryNRQL(urls.origin, config.originQueryKey, nrqlOrigin);

  if (resultOrigin === null) {
    return;
  }

  const sourceEvents = resultOrigin?.results?.[0]?.events || [];

  if (sourceEvents.length >= config.queryMaxSourceEvents && untilTs - sinceTs > config.queryMinimumWindowMs) {
    const middleTs = sinceTs + Math.floor((untilTs - sinceTs) / 2);

    await processWindow(replication, context, sinceTs, middleTs, false, facetContext);
    await processWindow(replication, context, middleTs, untilTs, useNow, facetContext);
    return;
  }

  if (sourceEvents.length >= config.queryMaxSourceEvents && untilTs - sinceTs > config.queryAbsoluteMinimumWindowMs) {
    const middleTs = sinceTs + Math.floor((untilTs - sinceTs) / 2);

    await processWindow(replication, context, sinceTs, middleTs, false, facetContext);
    await processWindow(replication, context, middleTs, untilTs, useNow, facetContext);
    return;
  }

  if (sourceEvents.length === 0) {
    currentWindowLog = {
      ...getWindowLog(sinceTs, untilTs, useNow),
      ...getFacetWindowLog(facetContext, untilTs),
    };
    if (facetContext && !CLI_OPTIONS.checkLocal) {
      setFacetCoverage(facetContext.facetValue, untilTs, facetContext.coverageStartTs);
    } else if (!CLI_OPTIONS.checkLocal) {
      storage.markQueryCovered(originQueryHash);
    }
    logTotals();
    return;
  }

  const originEvents = sourceEvents.map((evt) => {
    const copy = { ...evt };
    copy.hash = generateSHA256Hash(evt);
    copy.eventType = context.destEventType;
    return copy;
  });
  totals.evaluated += originEvents.length;

  const nrqlDest = renderTemplate(context.destinationHashQueryTemplate, templateValues);
  const resultDest = await queryNRQL(urls.destination, config.destinationQueryKey, nrqlDest);
  const existingHashes = new Set(resultDest?.results?.[0]?.events?.map((e) => e.hash) || []);
  totals.destinationHashes += existingHashes.size;

  const newEvents = originEvents.filter((evt) => !existingHashes.has(evt.hash));
  const duplicatedEvents = originEvents.length - newEvents.length;
  totals.newEvents += newEvents.length;
  totals.omitted += duplicatedEvents;
  currentWindowLog = {
    ...getWindowLog(sinceTs, untilTs, useNow),
    ...getFacetWindowLog(facetContext, untilTs),
  };

  if (CLI_OPTIONS.checkLocal) {
    logTotals();
    return;
  }

  pendingEvents.push(...newEvents);

  if (newEvents.length === 0) {
    if (facetContext) {
      setFacetCoverage(facetContext.facetValue, untilTs, facetContext.coverageStartTs);
    } else {
      storage.markQueryCovered(originQueryHash);
    }
  } else if (facetContext) {
    trackPendingFacetCoverage(facetContext.facetValue, untilTs, facetContext.coverageStartTs, newEvents.length);
  } else {
    trackPendingCoveredQuery(originQueryHash, newEvents.length);
  }

  logTotals();

  if (newEvents.length === 0) {
    return;
  }

  const canSend = await shouldSendEvents(newEvents, {
    windowLabel,
    sourceEventType: context.sourceEventType,
    destEventType: context.destEventType,
  });

  if (!canSend) {
    totals.omitted += newEvents.length;
    pendingEvents.splice(pendingEvents.length - newEvents.length, newEvents.length);
    if (facetContext) {
      untrackPendingFacetCoverage(facetContext.facetValue, untilTs);
    } else {
      untrackPendingCoveredQuery(originQueryHash);
    }
    logTotals();
    return;
  }

  await flushPendingEvents(config.destinationInsertKey, useNow);
}

async function replicate(replication) {
  const sourceEventType = replication.sourceEventType;
  const destEventType = replication.destinationEventType;
  const sourceQueryTemplate = replication.sourceQuery;
  const destinationHashQueryTemplate = replication.destinationHashQuery;

  if (!sourceEventType || !destEventType) {
    throw new Error("Cada replicacion debe definir source_event_type y destination_event_type.");
  }

  const context = {
    sourceEventType,
    destEventType,
    sourceQueryTemplate,
    destinationHashQueryTemplate,
  };

  if (config.facetsEnabled) {
    await replicateByFacets(replication, context);
    return;
  }

  const windows = getConfiguredWindows();

  for (const window of windows) {
    await processWindow(replication, context, window.sinceTs, window.untilTs, window.useNow);
  }
}

function buildFacetReplication(replication, facetValue) {
  const baseWhere = replication.where || "";
  const facetTemplateValues = getFacetTemplateValues(facetValue);

  return {
    ...replication,
    where: renderTemplate(config.facetWhereTemplate, {
      ...replication,
      where: baseWhere,
      ...facetTemplateValues,
    }),
  };
}

async function replicateByFacets(replication, context) {
  const stepMs = parseWindowExpression(config.timeWindowRange);
  const globalStartTs = getStartTimestamp(config.timeWindowDaysAgo);
  const endTs = getEndTimestamp();

  for (const facetValue of facetValues) {
    const facetKey = getFacetKey(facetValue);
    const normalizedFacet = normalizeFacetValue(facetValue);
    const coverage = parseFacetCoverage(normalizedFacet.coverage, globalStartTs);
    const startTs = Math.max(globalStartTs, coverage.newestTs);

    if (startTs >= endTs) {
      continue;
    }

    const facetReplication = buildFacetReplication(replication, normalizedFacet);
    const windows = getWindowsFromRange(startTs, endTs, stepMs);
    const facetContext = {
      facetValue: facetKey,
      facetKey,
      coverageStartTs: coverage.startTs,
    };

    for (const window of windows) {
      await processWindow(facetReplication, context, window.sinceTs, window.untilTs, window.useNow, facetContext);
    }
  }
}

async function discoverFacets({ persist = true, resetCoverage = false } = {}) {
  if (!config.facetDiscoveryQuery) {
    throw new Error("runtime_config.facet_discovery_query es requerido para descubrir facets.");
  }

  const urls = getUrls();
  const result = await queryNRQL(urls.origin, config.originQueryKey, config.facetDiscoveryQuery);

  if (result === null) {
    facetValues = storage.getActiveFacets();
    logObject({
      estado: "descubrimiento facets fallido",
      detalle: "se conservan facets activos existentes",
      storage: path.basename(storage.dbPath),
      "facets activos": facetValues.length,
    });
    return;
  }

  const values = extractFacetValues(result);
  const existingCoverage = new Map(
    (facetValues || []).map((value) => {
      const normalized = normalizeFacetValue(value);
      return [normalized.key, normalized.coverage];
    })
  );
  const startTs = getStartTimestamp(config.timeWindowDaysAgo);
  const discoveredValues = values.map((value) => ({
    ...value,
    coverage: resetCoverage
      ? { newestTs: startTs, startTs }
      : existingCoverage.get(value.key) || { newestTs: startTs, startTs },
  }));

  if (persist) {
    storage.upsertFacets(discoveredValues, { startTs, resetCoverage });
    facetValues = storage.getActiveFacets();
  } else {
    facetValues = discoveredValues;
  }

  logObject({
    "facets descubiertos": values.length,
    facet: config.facetName,
    storage: path.basename(storage.dbPath),
    "facets guardados": persist,
    "coverage reiniciada": resetCoverage,
  });
}

(async () => {
  try {
    if (CLI_OPTIONS.dbConsole) {
      runDbConsole(CLI_OPTIONS.dbConsoleArgs);
      return;
    }

    bootstrapRuntime();

    if (shouldExitByFreshnessGuard()) {
      return;
    }

    if (!CLI_OPTIONS.checkLocal) {
      storage.touchOperationalState();
    }

    if (config.facetsEnabled) {
      await discoverFacets({
        persist: !CLI_OPTIONS.checkLocal,
        resetCoverage: CLI_OPTIONS.resetCoverage,
      });
    }

    if (CLI_OPTIONS.discoverFacets) {
      return;
    }

    for (const replication of config.replications) {
      await replicate(replication);
    }

    await flushPendingEvents(config.destinationInsertKey, true);
  } finally {
    storage?.close();
  }
})().catch((error) => {
  console.error(JSON.stringify({ error: error.message }, null, 2));
  process.exitCode = 1;
});
