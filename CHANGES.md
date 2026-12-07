# Changes by Version

Release Notes.

## 0.13.0

### Features

- Store trace binary tags (`TAG_TYPE_DATA_BINARY`) only in trace core storage instead of copying them into every secondary index (sidx), and keep sidx queries from loading the binary columns that existing parts still hold. Old sidx parts stay readable and lose the columns as merges rewrite them; query results are unchanged. A trace query condition on a binary tag, including `= null`, is now rejected with "binary tags cannot be filtered". Fixes [apache/skywalking#14282](https://github.com/apache/skywalking/issues/14282).

## 0.11.1

### Bug Fixes

- Enforce the Canopy readonly role on the `/monitoring/*` proxy the same way as `/api/*`.

## 0.11.0
