# Simple guide to the Prometheus SQL

## Running the program

The program finds its files from the project folder. You can run it from the
project folder or from `src/`:

```sh
cargo run --release
```

By default, it reads every top-level `.json` file in the `input/` directory,
combines their alerts, and writes `output/Promethus_output.json`. Set
`PROMETHEUS_INPUT_FILE` to a JSON file or a directory to change the input.
`PROMETHEUS_SCHEMA_FILE` and `OUTPUT_FILE` can override the schema and output
paths. Relative paths start from the project folder.

## Why DynamoDB field names are changed

The DynamoDB tables use names such as `Endclass Name` and `Node Name`.
The SQL uses names without spaces, such as `endclass_name` and `node_name`.
Before running SQL, the program changes table column names to lowercase and
uses underscores instead of spaces. If two names become the same after this
change, the program reports an error.

The Identifier SQL uses both the normalized alert data and the calculated
fields. Both can have a `severity` column. To avoid a SQL ambiguity error,
the calculated-fields table leaves out columns that already exist in the
normalized alert data.

The ACT table stores `Flag Alarm Bis` and `Flag Group` as `Y` or `N`, but
the schema expects numbers. The program changes these to `1` or `0`.
The Spectrum table stores `Build Stage` as text, for example `Live`. The
schema now keeps that text instead of trying to convert it to a number.

## Why some output fields are null

The SQL looks for exact matches:

- ACT: the table's `Class` must match the alert's calculated `Class`, and
  `Endclass Name` must match the alert's `labels.alertname`.
- Spectrum: the table's `Node Name` must match the calculated `Node`. Usually
  this comes from the alert's `labels.instance`.

If a matching table row is not found, its output fields are null. The original
four alerts did not match the live ACT and Spectrum rows, so fields such as
`SubClass` and `IP_Address` were null. This does not mean the output file
could not be written.

If an alert does not contain `kafka.topic_name`, the program uses the selected
schema name as the topic. The default schema is `prometheus_7957`.

Some output fields are always null because the schema has no SQL rule or
lookup for them yet. In the matched sample, these are:
`ChangeRefMWM`, `EndClassStatus`, `ExpireTime`, `NetcoolEventAction`,
`NodeSubSystem`, `OriginalSeverity`, `ServerName`, `ServerSerial`,
`SevIncreaseTime`, `StateChange`, `SuppressEscl`, and `Tally`.
They need a rule or a default value before the program can fill them.

## Make a sample that matches the tables

To create a separate test input using rows from the configured ACT and
Spectrum tables, run:

```sh
cargo run --release -- --generate-matched-input
```

This creates `src/Promethus_matched_input.json`. It keeps the original input
files unchanged and creates one alert whose name and node match table rows.
For a directory input, the first JSON file in filename order is used as the
sample template. The sample also adds the topic needed to calculate the class.

Run the program with that sample and write a separate output:

```sh
PROMETHEUS_INPUT_FILE=src/Promethus_matched_input.json \
OUTPUT_FILE=Promethus_matched_output.json \
cargo run --release
```

The test sample is for checking enrichment; it should not replace real
production alerts.

## Run the offline SQL test

This test uses the supplied input and schema plus example ACT and Spectrum
rows. It checks that the SQL fills fields when the lookup values match.
It does not contact AWS.

```sh
cargo test --release --bin dynamo_to_parquet
```
