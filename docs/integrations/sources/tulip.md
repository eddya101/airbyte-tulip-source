# Tulip

This page contains the setup guide and reference information for the Tulip source connector.

## Prerequisites

- A Tulip instance (e.g., `yourcompany.tulip.co`)
- An API token with the **tables:read** scope

## Setup Guide

### Step 1: Create a Tulip API Token

1. Log in to your Tulip instance.
2. Navigate to **Account Settings > API Tokens**.
3. Click **Create API Token**.
4. Grant the **tables:read** scope.
5. Copy the **API Key** and **API Secret**.

### Step 2: Configure the Connector

| Field | Required | Description |
|-------|----------|-------------|
| Tulip Subdomain | Yes | Your Tulip instance subdomain (e.g., `acme` for `acme.tulip.co`). |
| API Key | Yes | The API key from Step 1. |
| API Secret | Yes | The API secret from Step 1. |
| Workspace ID | No | Provide this for workspace-scoped API keys. Found in your workspace settings URL. |
| Sync Start Date | No | ISO 8601 timestamp (e.g., `2025-01-01T00:00:00Z`). Records updated before this date are skipped during the initial sync. |
| Custom Filter JSON | No | A JSON array of Tulip API filter objects applied to every request. See the [Tulip API documentation](https://support.tulip.co/docs/tulip-api) for filter syntax. |
| Column Naming | No | `id` names destination columns with the Tulip column ID alone, so renaming a column label in Tulip never orphans the destination column. `label_and_id` (the default) uses `<label>__<id>`. See [Column naming](#column-naming). |

## Supported Sync Modes

| Feature | Supported |
|---------|-----------|
| Full Refresh | Yes |
| Incremental - Append + Dedup | Yes |
| Namespaces | No |

## Supported Streams

This connector dynamically discovers all Tulip Tables accessible to the configured API token. Each table is exposed as an independent, selectable stream. Stream names use the format `label__id` (e.g., `production_orders__abc123`). Stream names are not affected by the Column Naming setting.

### Schema Discovery

Schemas are fetched live from the Tulip API on every discover run. When columns are added or removed in Tulip, the schema updates automatically on the next sync.

### System Fields

Every stream includes these fields:

| Field | Type | Description |
|-------|------|-------------|
| `id` | string | Record primary key |
| `_createdAt` | string (date-time) | Record creation timestamp |
| `_updatedAt` | string (date-time) | Last update timestamp |
| `_sequenceNumber` | integer | Monotonically increasing sequence number |

### Type Mapping

| Tulip Type | Airbyte Type |
|-----------|-------------|
| integer | integer |
| float | number |
| boolean | boolean |
| timestamp | string (date-time) |
| datetime | string (date-time) |
| interval | integer (milliseconds) |
| color | string (JSON-serialized) |
| user | string |
| tableLink | *excluded* |
| All others | string |

All fields are nullable.

## Column naming

Tulip column IDs never change, but column labels can be renamed at any time. The **Column Naming** setting controls whether the label is part of the destination column name.

| Setting | Column name | After renaming the label in Tulip |
|---------|-------------|-----------------------------------|
| `id` (recommended) | `xfkds_machine` | Unchanged. The sync continues into the same column. |
| `label_and_id` (default) | `machine__xfkds_machine` | A new column `machine_name__xfkds_machine` appears. The old column stops updating. |

Airbyte identifies a field only by its name, so it sees a renamed column as one field removed and another added. With `label_and_id`, a Tulip label rename therefore creates a new destination column and leaves the old one stale. With `id`, a label rename changes nothing Airbyte can see.

Connections created before this setting existed have no value saved and keep `label_and_id`. Choose `id` for new connections.

With `id`, each column's current Tulip label is also set as the `title` of its field in the Airbyte schema.

IDs are lowercased, characters other than letters, digits and underscores are removed, and a leading digit is prefixed with `field_`. If two columns in one table would end up with the same name, or a name would collide with a system field, the sync fails with an error rather than overwriting one column with another.

## Column metadata stream

Every connection also exposes a `tulip_column_metadata` stream (full refresh only). It has one row per column per table, rebuilt on every sync:

| Field | Description |
|-------|-------------|
| `table_id`, `table_label` | The Tulip table. |
| `stream_name` | The stream (destination table) name for the table. |
| `column_id` | The stable Tulip column ID. |
| `column_label` | The column's current label in Tulip. |
| `column_name` | The exact column name this connector emits for it. |
| `data_type` | The Tulip data type. |
| `is_system_field` | `true` for `id`, `_createdAt`, `_updatedAt`, `_sequenceNumber`. |
| `is_excluded` | `true` for columns that are not synced (`tableLink`). |
| `extracted_at` | When this snapshot was taken. |

Use it to present readable names in a destination view by joining on `column_name`.

- **Full refresh \| Append** keeps a snapshot every sync, so label changes can be detected by comparing consecutive snapshots.
- **Full refresh \| Overwrite** keeps the current state only.

Example Snowflake queries (adapt the schema and table names; not run against a live warehouse):

```sql
-- Build the select list for a readable view of one table, from the latest snapshot
WITH latest AS (
  SELECT * FROM tulip_column_metadata
  QUALIFY extracted_at = MAX(extracted_at) OVER ()
)
SELECT LISTAGG(
         IFF(is_system_field, column_name, column_name || ' AS "' || column_label || '"'),
         ', '
       ) WITHIN GROUP (ORDER BY column_id)
FROM latest
WHERE stream_name = 'machines__tbl1' AND NOT is_excluded;

-- Find columns whose label changed between syncs (requires Append)
SELECT table_id, column_id, previous_label, column_label, extracted_at
FROM (
  SELECT table_id, column_id, column_label, extracted_at,
         LAG(column_label) OVER (PARTITION BY table_id, column_id ORDER BY extracted_at) AS previous_label
  FROM tulip_column_metadata
)
WHERE previous_label IS NOT NULL AND previous_label <> column_label;
```

## Switching an existing connection to ID column names

Switching creates new columns named by ID. The existing `label__id` columns stop receiving data. Anything that reads them, such as views, dashboards and queries, must be pointed at the new columns.

1. Upgrade the connector to a version with the Column Naming setting.
2. Edit the source and set **Column Naming** to `id`.
3. Refresh the source schema on the connection and apply the changes.
4. Run a full refresh of the affected streams so history lands under the new column names. An incremental sync alone does not backfill rows that have not changed since the last cursor.
5. Select the `tulip_column_metadata` stream (Full refresh \| Append) and build views over the new columns.
6. Once nothing reads the old `label__id` columns, drop them.

## Incremental Sync Details

The connector uses a two-phase incremental strategy:

1. **BOOTSTRAP** — On the first sync, fetches all historical records ordered by `_sequenceNumber`. Completes when a batch returns fewer than 100 records.
2. **INCREMENTAL** — On subsequent syncs, fetches records where `_updatedAt` is greater than the last sync timestamp (with a 60-second lookback to catch concurrent updates). This captures both new and updated records.

State is checkpointed every 500 records. The `_updatedAt` cursor is frozen during a sync run and only advanced after the sync completes, ensuring no data loss if the sync is interrupted.

## Rate Limiting

The connector respects Tulip's 50 requests/second API rate limit using:

- **Proactive throttling** — A shared rate limiter (45 req/s with headroom) across all streams.
- **Reactive backoff** — Automatic retry with `Retry-After` header parsing on HTTP 429 responses.

## Changelog

| Version | Date | Description |
|---------|------|-------------|
| 0.2.0 | 2026-11-27 | Add `column_naming` setting (`id` or `label_and_id`, default `label_and_id`) so label renames in Tulip no longer orphan destination columns; add `tulip_column_metadata` stream; fail on column name collisions |
| 0.1.0 | 2026-02-13 | Initial release: multi-table sync, dynamic schema discovery, incremental sync, rate limiting |
