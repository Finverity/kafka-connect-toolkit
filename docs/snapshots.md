# Snapshots

A snapshot re-reads rows that already exist in a source table and emits them to its topic, so a
replica (or any other consumer) gets the data that was there before it started listening. This page
covers when Debezium snapshots on its own, the snapshots `sync` triggers, and how to run one by hand.

## Default: `snapshot.mode: when_needed`

Every source connector runs with `snapshot.mode=when_needed` unless the service sets
`snapshot_mode`. Debezium then takes a full snapshot only when:

- the connector has no stored offsets — the first time a connector with that name starts; or
- the stored offset points at WAL the server no longer has — for example after the slot was
  invalidated or dropped.

Restarts, redeploys, pause/resume and configuration updates do **not** snapshot. Neither does
deleting and recreating a connector under the same name: Kafka Connect keeps its offsets.

## Automatic snapshots on `sync`

`sync` sends an **incremental** snapshot signal for a sink's `source_table` when:

| Change                                                   | Why it needs a snapshot                    |
| -------------------------------------------------------- | ------------------------------------------ |
| a sink that does not exist on the cluster yet            | the new replica table is empty             |
| an existing sink whose replicated columns gained entries | existing replica rows lack the new columns |

Added columns are detected from `fields.whitelist` (Confluent sink) or
`transforms.filterColumns.include` (any sink), so both JDBC sinks are covered as long as the entry
lists `columns`. A sink is named after its target table, so changing `target_table` (or
`source_table` without `target_table`) creates a new connector and counts as a new sink.

How the signal is sent:

1. The toolkit reads the **registered source connector's** configuration from Kafka Connect and
   connects to the source database with its `database.hostname`, `database.port`,
   `database.dbname`, `database.user` and `database.password` — or with `CLI_DB_HOST` /
   `CLI_DB_PORT` instead of the host and port when set.
2. It inserts one row into the service's signal table, in the schema the source connector reads
   ([schema resolution](configuration.md#schemas-and-physical-databases)):

   ```sql
   INSERT INTO public.debezium_signal_orders_service (id, type, data)
   VALUES ('<uuid>', 'execute-snapshot', '{"data-collections":["public.customers"]}');
   ```

3. The source connector picks the row up (`signal.enabled.channels=source`) and snapshots the table
   in the background, interleaved with streaming.

The signal is sent **before** the sink is created or updated, and the run's snapshot summary lists
each triggered signal (connector, service, table, reason, signal id) and each skipped one with its
reason. A skipped signal never fails `sync`.

### When the automatic signal does not happen

- **The source connector does not exist yet.** Skipped on purpose: the new source starts without
  offsets and snapshots every captured table itself.
- **The CLI cannot reach the database under the connector's host name.** Typical when Connect runs
  in Docker and the CLI on the host: the signal fails and is listed under `skipped`. Set
  `CLI_DB_HOST` / `CLI_DB_PORT`, or send the signal by hand.
- **A column was removed, renamed or retyped**, or the entry has no `columns` list. Not detected.
- **`plan` / `--dry-run`.** Nothing is written, signals included.

## Running a snapshot by hand

Insert the signal into the source service's database:

```sql
-- start an incremental snapshot of two tables
INSERT INTO public.debezium_signal_orders_service (id, type, data)
VALUES (gen_random_uuid()::text, 'execute-snapshot',
        '{"data-collections": ["public.customers", "public.orders"], "type": "incremental"}');

-- stop a running incremental snapshot (omit data-collections to stop all of it)
INSERT INTO public.debezium_signal_orders_service (id, type, data)
VALUES (gen_random_uuid()::text, 'stop-snapshot',
        '{"data-collections": ["public.customers"], "type": "incremental"}');
```

Table names in `data-collections` are `<schema>.<table>`, and the table must be in the connector's
`tables`. The signal table is `<schema>.debezium_signal_<service key>`; `prepare` creates it, or your
own migrations can. When a schema change needs a backfill, inserting the signal from the migration
itself keeps code and data in step — schema-qualify it with the schema your deployment uses.

`"type": "blocking"` runs a blocking snapshot instead: streaming pauses until it finishes. Avoid it
on busy production tables.

### What does not work

- **`snapshot_mode: initial` plus `sync`.** `initial` snapshots only when the connector has no
  offsets, so on an existing connector it does nothing. Use a signal.
- **`stop` then `resume`.** That pauses and resumes; it neither restarts the connector nor snapshots.

## Effects of a snapshot

- Every row of the table is re-emitted to its topic with `op: "r"`. **Every** consumer of that topic
  receives it — all sinks of the table, not only the new one.
- Sinks upsert, so replaying rows is idempotent for replica tables.
- Large tables mean load on the source database, Kafka and every target. Schedule big backfills
  outside peak hours.

## Checking progress

Names below are those of the [quickstart](../examples/README.md).

```bash
# connector and task state; a failed task shows its trace
curl -s http://localhost:28083/connectors/quickstart-source-orders_service-all-events/status | jq

# snapshot events on the topic
docker compose -f examples/docker-compose.yml exec kafka kafka-console-consumer \
  --bootstrap-server kafka:29092 --topic dbz.quickstart.public.customers \
  --from-beginning --timeout-ms 5000 | grep '"op":"r"'

# rows arrived in the replica
psql postgresql://postgres:postgres@localhost:25432/billing -c 'SELECT COUNT(*) FROM customers'

# signals sent to the source database
psql postgresql://postgres:postgres@localhost:25432/orders -c 'SELECT id, type, data FROM debezium_signal_orders_service'
```

Rows that reach a sink but fail to write go to its dead-letter topic, `<sink connector name>-dlq`.
