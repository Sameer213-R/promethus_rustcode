# Execution flow and output field mapping

This note explains how `cargo run --release` turns the alert inputs and the two
DynamoDB tables into Netcool event JSON.

## Files and configuration

- Input alerts: all top-level `.json` files in [`input/`](input/)
- Field mappings and SQL: [`src/Promethus_schema.json`](src/Promethus_schema.json)
- Generated events: [`output/Promethus_output.json`](output/Promethus_output.json)
- Main implementation: [`src/main.rs`](src/main.rs)
- AWS region and table names are read from `.env`. The program treats table 1
  as the ACT/alarm table and table 2 as the Spectrum node table.

`PROMETHEUS_INPUT_FILE` can point to either one JSON file or a directory of
JSON files. The schema and output paths can be overridden with
`PROMETHEUS_SCHEMA_FILE` and `OUTPUT_FILE`.

## Processing steps

At startup the program loads `.env`, reads every top-level `.json` file in the
input directory in filename order, and combines their `alerts` arrays. A
single JSON file can also be selected with `PROMETHEUS_INPUT_FILE`. The
data-processing flow then begins by building DataFusion tables from DynamoDB:

1. **Scan DynamoDB.** It scans both configured tables, following pagination
   keys until each table is fully read.
2. **Convert DynamoDB items.** DynamoDB values become JSON values. Attribute
   names are changed to SQL-friendly names: for example, `Endclass Name`
   becomes `endclass_name`. `Y`/`N` values in `Flag Alarm Bis` become `1`/`0`.
3. **Create DataFusion tables.** The program infers an Arrow schema from each
   set of records and creates record batches. It registers them as
   `act_df`/`act_table` and `spectrum_df`/`spectrum_table` for SQL queries.
4. **Normalize each alert.** `normalized_schema` maps nested JSON paths to
   columns. For example, `labels.alertname` becomes `alertname`, and
   `annotations.description` becomes `description`. Each normalized alert is
   registered as `normalized_df`.
5. **Run rule SQL.** `rules_enrichment` SQL runs in `processing_order`.
   Results such as `node`, `class`, and `severity` are saved as output fields
   and, when needed by later SQL, collected into a temporary `rules_output`
   table. `Identifier` is one such later calculation.
6. **Look up ACT and Spectrum data.** The `act_enrichment` and
   `spectrum_enrichment` SQL uses `normalized_df` and `rules_output` to find
   the matching database rows. ACT is matched by alert name and class.
   Spectrum is matched by node name after `Node` has been resolved from the
   alert instance IP address.
7. **Complete the Netcool event.** Missing standard event fields receive the
   defaults shown below. Fields that have no source mapping remain `null`.
8. **Write output.** Each alert from every input file produces one event. The
   program writes all events together as a JSON array to
   `output/Promethus_output.json`, creating the output directory if needed.

The local CSV files are sample/reference data; `cargo run --release` reads the
configured DynamoDB tables. The optional `--generate-matched-input` mode writes
a DynamoDB-matched sample input to `input/promethus_input.son`.

## Example: first alert

The first alert in the current input has:

```json
{
  "alertname": "Power Supply Failure",
  "instance": "10.2.0.1:9100",
  "oid": "1.3.6.1.4.1.323.5.3.891.1.2.102",
  "severity": "critical",
  "status": "firing"
}
```

The steps for this alert are:

1. There is no `kafka.topic_name`, so the program reads class `891` from the
   OID segment after `323.5.3`. It uses `prometheus_891` as the normalized
   topic. If an OID class cannot be read, it falls back to the selected schema
   name.
2. The instance IP `10.2.0.1` matches the Spectrum table row for
   `MUM-NET-001`. Therefore `Node` becomes `MUM-NET-001`; the port `:9100` is
   removed for the IP lookup.
3. ACT is queried for class `891` and alert name `Power Supply Failure`.
   From that row, class `891`, subclass `11`, endclass `102`, and subclass name
   `Hardware` produce:
   - `SubClass`: `891` + `011` = `891011`
   - `EndClass`: `891` + `011` + `102` = `891011102`
   - `SubClass_Name`: `891011 Hardware`
   - `EndClass_Name`: `891011102 Power Supply Failure`
4. The severity rule maps `critical` to `5`; `Summary` uses the non-empty
   description annotation.
5. The generated event includes Spectrum values such as IP `10.2.0.1`,
   node type `Probe`, vendor `NETSCOUT`, and node ID `ND00001`.

This is the shape of the result (unrelated fields omitted):

```json
{
  "AlertGroup": "Power Supply Failure",
  "Class": 891,
  "SubClass": "891011",
  "EndClass": "891011102",
  "SubClass_Name": "891011 Hardware",
  "EndClass_Name": "891011102 Power Supply Failure",
  "Node": "MUM-NET-001",
  "IP_Address": "10.2.0.1",
  "Severity": 5,
  "EventSource": "prometheus_891"
}
```

The `EndClass` SQL preserves three-digit endclass values. The output field is
built by padding values shorter than two digits, without truncating longer
values.

## How output fields are calculated

### Alert and rules

| Output field | Calculation |
| --- | --- |
| `Node` | Spectrum node name found by matching the alert instance IP. If there is no match, uses the instance; if the instance is empty, uses `Prometheus Source`. |
| `AlertGroup` | Alert `labels.alertname`. |
| `AlertKey` | Alert `labels.job`, or `Container` if job is empty. |
| `Severity` | `resolved` status gives `1`; otherwise `critical`=`5`, `major`=`4`, `minor`=`3`, `warning`=`2`, and other values=`1`. |
| `Summary` | First non-empty value among description, summary annotation, and message. |
| `Class` | Digits in the normalized Kafka topic. If the input has no topic, the topic is inferred from OID class `...323.5.3.<class>...`; if that also fails, the selected schema name is used. |
| `EventSource` | Normalized topic, except topics containing `PCF-APP20894` become `EE Infra Prometheus`. |
| `ExtendedAttr` | Semicolon-separated alert labels, status, annotations, and start/end timestamps. |
| `FirstOccurrence` | Alert `startsAt`. |
| `LastOccurrence` | Alert `endsAt`. |
| `Identifier` | `Node`, `AlertKey`, alert name, a status/severity code (`2` for resolved, `1` for recognized severity, otherwise `0`), and `Prometheus Alert Manager`. |

### ACT/alarm table

ACT matching requires both `act.endclass_name = alertname` and
`act.class = Class`.

| Output field | Calculation |
| --- | --- |
| `SubClass` | Class followed by subclass padded to at least 3 digits. |
| `EndClass` | Class + subclass padded to at least 3 digits + endclass padded to at least 2 digits. Longer endclass values are kept intact. |
| `SubClass_Name` | Class + padded subclass + a space + subclass name with parentheses removed. |
| `EndClass_Name` | `EndClass` code + a space + ACT endclass name. |
| `FlagAlarmBIS` | ACT `flag_alarm_bis`; `Y`/`N` becomes `1`/`0`. |
| `FlagGroup` | ACT `flag_group`; `Y`/`N` becomes `1`/`0`, other group names remain text. |

### Spectrum node table

The Spectrum lookup uses the resolved `Node` value to read the matching row.

| Output field | Spectrum source |
| --- | --- |
| `IP_Address` | `ip_address` |
| `NodeType` | `node_type` |
| `Vendor` | `manufacturer` |
| `NodeBiSStatus` | `build_stage` |
| `SpectrumNodeID` | `node_id` |
| `NodeAlias` | `node_name` |
| `NodeID` | `node_id` |
| `Location` | `location_desc` |
| `NodeSubSystem` | `network_type` |

### Standard values and fields without a source

| Output field(s) | Value |
| --- | --- |
| `NetcoolEventAction` | `insert` |
| `Manager` | `galaxy_es_bus_prometheus` |
| `Agent`, `Service`, `ParentID`, `ParentIdentifier`, `TicketDescription` | Empty string |
| `StateChange` | `FirstOccurrence` |
| `InternalLast` | `LastOccurrence` |
| `Tally` | `1` |
| `ExpireTime`, `SuppressEscl`, `Poll`, `Type`, `OwnerUID`, `OwnerGID`, `Acknowledged`, `Serial`, `TicketPriority`, `FlexFlag`, `SevIncreaseTimeFlag`, `TicketFlag`, `TicketStatus`, `AlertPriority`, `Reannounce` | `0` |
| `TNRID` | `10` |
| `NTRID` | Empty string |
| `QuietPeriod` | `1200` |
| `OnTime`, `TicketTime`, `SevIncreaseTime` | `1970-01-01T00:00:00Z` |
| `Own_Time` | `1970-01-01T01:00:00` |
| `SevIncreaseTime_Flag`, `Fleeting`, `HighPriority`, `ReAnnotated` | `0` |
| `EndClassStatus` | `BAU` when no enrichment value is supplied |
| `OriginalSeverity` | Same value as `Severity` |
| `NodeAlias`, `Location`, `NodeID` | Spectrum lookup value; fallback is the default in `src/main.rs` when lookup data is absent. |
| `ChangeRefMWM`, `ScopeID`, `ServerName`, `ServerSerial` | `null`: no SQL mapping currently supplies these fields. |
