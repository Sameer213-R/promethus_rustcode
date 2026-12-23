use std::collections::{HashMap, HashSet};
use std::env;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::{Context, Result, bail};
use aws_config::{BehaviorVersion, Region};
use aws_sdk_dynamodb::types::AttributeValue;
use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::json::reader::{ReaderBuilder, infer_json_schema_from_iterator};
use datafusion::arrow::json::writer::ArrayWriter;
use datafusion::prelude::SessionContext;
use serde_json::{Map, Value, json};

const DEFAULT_INPUT_PATH: &str = "input";
const DEFAULT_SCHEMA_FILE: &str = "src/Promethus_schema.json";
const DEFAULT_OUTPUT_FILE: &str = "output/Promethus_output.json";
const DEFAULT_MATCHED_INPUT_FILE: &str = "input/promethus_input.json";

fn dynamodb_value(value: &AttributeValue) -> Result<Value> {
    match value {
        AttributeValue::S(value) => Ok(json!(value)),
        AttributeValue::N(value) => {
            if let Ok(number) = value.parse::<i64>() {
                Ok(json!(number))
            } else if let Ok(number) = value.parse::<u64>() {
                Ok(json!(number))
            } else if let Ok(number) = value.parse::<f64>() {
                Ok(json!(number))
            } else {
                Ok(json!(value))
            }
        }
        AttributeValue::Bool(value) => Ok(json!(value)),
        AttributeValue::Null(_) => Ok(Value::Null),
        AttributeValue::L(values) => Ok(Value::Array(
            values
                .iter()
                .map(dynamodb_value)
                .collect::<Result<Vec<_>>>()?,
        )),
        AttributeValue::M(values) => Ok(Value::Object(
            values
                .iter()
                .map(|(key, value)| Ok((key.clone(), dynamodb_value(value)?)))
                .collect::<Result<Map<_, _>>>()?,
        )),
        AttributeValue::Ss(values) => Ok(json!(values)),
        AttributeValue::Ns(values) => Ok(Value::Array(
            values
                .iter()
                .map(|value| {
                    value
                        .parse::<i64>()
                        .map(|number| json!(number))
                        .or_else(|_| value.parse::<u64>().map(|number| json!(number)))
                        .or_else(|_| value.parse::<f64>().map(|number| json!(number)))
                        .unwrap_or_else(|_| json!(value))
                })
                .collect(),
        )),
        AttributeValue::B(value) => Ok(json!(value.as_ref())),
        AttributeValue::Bs(values) => Ok(json!(
            values
                .iter()
                .map(|value| value.as_ref())
                .collect::<Vec<_>>()
        )),
        _ => bail!("Unsupported DynamoDB attribute value type"),
    }
}

fn normalize_column_name(name: &str) -> String {
    let mut normalized = String::new();
    let mut separator_pending = false;

    for character in name.chars() {
        if character.is_ascii_alphanumeric() {
            if separator_pending && !normalized.is_empty() {
                normalized.push('_');
            }
            normalized.push(character.to_ascii_lowercase());
            separator_pending = false;
        } else {
            separator_pending = true;
        }
    }

    normalized
}

fn normalize_column_value(column: &str, value: Value) -> Value {
    if matches!(column, "flag_alarm_bis" | "flag_group") {
        let numeric_flag =
            value
                .as_str()
                .and_then(|value| match value.trim().to_ascii_uppercase().as_str() {
                    "Y" | "YES" | "TRUE" => Some(1),
                    "N" | "NO" | "FALSE" => Some(0),
                    _ => None,
                });
        if let Some(number) = numeric_flag {
            return json!(number);
        }
    }

    value
}

fn dynamodb_item(item: &HashMap<String, AttributeValue>) -> Result<Value> {
    let mut normalized = Map::new();
    for (key, value) in item {
        let column = normalize_column_name(key);
        if column.is_empty() {
            bail!("DynamoDB item contains an attribute name with no SQL-safe characters");
        }
        if normalized.contains_key(&column) {
            bail!("DynamoDB item contains duplicate normalized column {column}");
        }
        normalized.insert(
            column.clone(),
            normalize_column_value(&column, dynamodb_value(value)?),
        );
    }
    Ok(Value::Object(normalized))
}

async fn scan_table(client: &aws_sdk_dynamodb::Client, table_name: &str) -> Result<Vec<Value>> {
    let mut records = Vec::new();
    let mut last_key = None;

    loop {
        let response = client
            .scan()
            .table_name(table_name)
            .set_exclusive_start_key(last_key)
            .send()
            .await
            .with_context(|| format!("Failed to scan DynamoDB table {table_name}"))?;

        for item in response.items.unwrap_or_default() {
            records.push(dynamodb_item(&item)?);
        }
        last_key = response.last_evaluated_key.filter(|key| !key.is_empty());
        if last_key.is_none() {
            break;
        }
    }

    if records.is_empty() {
        bail!("DynamoDB table {table_name} contains no items");
    }

    Ok(records)
}

fn records_to_batch(records: &[Value], source: &str) -> Result<RecordBatch> {
    if records.is_empty() {
        bail!("Cannot create a DataFusion DataFrame from empty {source} data");
    }

    let schema = Arc::new(infer_json_schema_from_iterator(
        records.iter().map(|record| Ok(record.clone())),
    )?);
    let mut decoder = ReaderBuilder::new(schema).build_decoder()?;
    decoder.serialize(records)?;
    decoder
        .flush()?
        .with_context(|| format!("No records decoded from {source}"))
}

fn path_value<'a>(value: &'a Value, path: &str) -> Option<&'a Value> {
    path.split('.')
        .try_fold(value, |current, key| current.get(key))
}

fn class_from_oid(alert: &Value) -> Option<i64> {
    let oid = path_value(alert, "labels.oid")?.as_str()?;
    oid.split('.')
        .collect::<Vec<_>>()
        .windows(4)
        .find_map(|parts| {
            (parts[0] == "323" && parts[1] == "5" && parts[2] == "3")
                .then(|| parts[3].parse::<i64>().ok())
                .flatten()
        })
}

fn schema_name_for_alert(
    alert: &Value,
    schema_root: &Value,
    preferred_schema_name: &str,
) -> String {
    let schemas = schema_root
        .as_object()
        .map(|schemas| schemas.keys().cloned().collect::<HashSet<_>>())
        .unwrap_or_default();

    if let Some(topic_name) = path_value(alert, "kafka.topic_name").and_then(Value::as_str) {
        if schemas.contains(topic_name) {
            return topic_name.to_string();
        }
    }

    for (label_path, environment_name) in [
        ("labels.cluster", "PROMETHEUS_SCHEMA_CLUSTER_MAP"),
        ("labels.instance", "PROMETHEUS_SCHEMA_IP_MAP"),
    ] {
        if let (Some(label), Ok(map_json)) = (
            path_value(alert, label_path).and_then(Value::as_str),
            env::var(environment_name),
        ) {
            if let Ok(map) = serde_json::from_str::<Value>(&map_json) {
                let key = if label_path == "labels.instance" {
                    label.split_once(':').map(|(host, _)| host).unwrap_or(label)
                } else {
                    label
                };
                if let Some(schema_name) = map
                    .get(key)
                    .and_then(Value::as_str)
                    .filter(|name| schemas.contains(*name))
                {
                    return schema_name.to_string();
                }
            }
        }
    }

    if let Some(class) = class_from_oid(alert) {
        let oid_schema_name = format!("prometheus_{class}");
        if schemas.contains(&oid_schema_name) {
            return oid_schema_name;
        }
    }

    preferred_schema_name.to_string()
}

fn normalized_record(alert: &Value, normalized_schema: &Value, schema_name: &str) -> Result<Value> {
    let fields = normalized_schema
        .as_object()
        .context("normalized_schema must be a JSON object")?;
    let mut normalized = Map::new();

    for (source_path, config) in fields {
        let column = config
            .get("col_n")
            .and_then(Value::as_str)
            .with_context(|| format!("normalized_schema.{source_path}.col_n is missing"))?;
        let value = path_value(alert, source_path)
            .filter(|value| !value.is_null())
            .cloned()
            .or_else(|| {
                (source_path == "kafka.topic_name").then(|| {
                    class_from_oid(alert)
                        .map(|class| json!(format!("prometheus_{class}")))
                        .unwrap_or_else(|| json!(schema_name))
                })
            })
            .unwrap_or(Value::Null);
        if value.is_null() && config.get("nullable").and_then(Value::as_bool) == Some(false) {
            bail!("Required alert field {source_path} is missing or null");
        }
        normalized.insert(column.to_string(), value);
    }

    Ok(Value::Object(normalized))
}

fn sql_alias(sql: &str) -> Result<&str> {
    let upper = sql.to_ascii_uppercase();
    let alias_position = upper
        .rfind(" AS ")
        .context("Configured SQL expression does not have an AS alias")?;
    sql[alias_position + 4..]
        .split_whitespace()
        .next()
        .context("Configured SQL alias is empty")
}

async fn query_first_value(ctx: &SessionContext, sql: &str) -> Result<Value> {
    let batches = ctx
        .sql(sql)
        .await
        .with_context(|| format!("Failed to plan schema SQL: {sql}"))?
        .collect()
        .await
        .with_context(|| format!("Failed to run schema SQL: {sql}"))?;

    if batches.is_empty() || batches[0].num_rows() == 0 {
        return Ok(Value::Null);
    }

    let mut encoded = Vec::new();
    {
        let mut writer = ArrayWriter::new(&mut encoded);
        let batch_refs = batches.iter().collect::<Vec<_>>();
        writer.write_batches(&batch_refs)?;
        writer.finish()?;
    }

    let rows: Vec<Value> = serde_json::from_slice(&encoded)?;
    Ok(rows
        .first()
        .and_then(Value::as_object)
        .and_then(|row| row.values().next())
        .cloned()
        .unwrap_or(Value::Null))
}

fn ordered_entries(section: &Value) -> Result<Vec<(String, Value)>> {
    let mut entries = section
        .as_object()
        .context("Schema enrichment section must be a JSON object")?
        .iter()
        .map(|(name, config)| {
            let order = config
                .get("processing_order")
                .and_then(Value::as_u64)
                .unwrap_or(u64::MAX);
            (order, name.clone(), config.clone())
        })
        .collect::<Vec<_>>();
    entries.sort_by_key(|(order, _, _)| *order);
    Ok(entries
        .into_iter()
        .map(|(_, name, config)| (name, config))
        .collect())
}

fn register_batch(ctx: &SessionContext, name: &str, batch: &RecordBatch) -> Result<()> {
    ctx.register_batch(name, batch.clone())
        .map(|_| ())
        .with_context(|| format!("Failed to register DataFusion DataFrame {name}"))
}

fn project_path(variable: &str, default: &str, project_root: &Path) -> PathBuf {
    let path = env::var_os(variable)
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from(default));
    if path.is_absolute() {
        path
    } else {
        project_root.join(path)
    }
}

fn input_json_files(path: &Path) -> Result<Vec<PathBuf>> {
    let is_json_file = |path: &Path| {
        path.extension()
            .and_then(|extension| extension.to_str())
            .is_some_and(|extension| extension.eq_ignore_ascii_case("json"))
    };

    if path.is_file() {
        if !is_json_file(path) {
            bail!("Input file {} is not a JSON file", path.display());
        }
        return Ok(vec![path.to_path_buf()]);
    }

    if !path.is_dir() {
        bail!("Input path {} is not a file or directory", path.display());
    }

    let mut files = fs::read_dir(path)
        .with_context(|| format!("Failed to read input directory {}", path.display()))?
        .map(|entry| {
            entry
                .map(|entry| entry.path())
                .with_context(|| format!("Failed to read an entry in {}", path.display()))
        })
        .collect::<Result<Vec<_>>>()?;
    files.retain(|file| file.is_file() && is_json_file(file));
    files.sort();

    if files.is_empty() {
        bail!("No JSON input files found in {}", path.display());
    }

    Ok(files)
}

fn alerts_from_inputs<'a>(input_files: &[PathBuf], inputs: &'a [Value]) -> Result<Vec<&'a Value>> {
    if input_files.len() != inputs.len() {
        bail!("Input file list does not match loaded input JSON values");
    }

    let mut alerts = Vec::new();
    for (input_file, input) in input_files.iter().zip(inputs) {
        let input_alerts = input
            .get("alerts")
            .and_then(Value::as_array)
            .with_context(|| {
                format!(
                    "Input JSON {} must have an alerts array",
                    input_file.display()
                )
            })?;
        alerts.extend(input_alerts);
    }

    if alerts.is_empty() {
        bail!("Input JSON files contain no alerts");
    }

    Ok(alerts)
}

fn write_json_file(path: &Path, value: &Value) -> Result<()> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)
            .with_context(|| format!("Failed to create directory {}", parent.display()))?;
    }

    fs::write(path, serde_json::to_vec_pretty(value)?)
        .with_context(|| format!("Failed to write JSON to {}", path.display()))
}

fn numeric_field(record: &Value, field: &str) -> Option<i64> {
    let value = record.get(field)?;
    value
        .as_i64()
        .or_else(|| value.as_u64().and_then(|number| i64::try_from(number).ok()))
        .or_else(|| {
            value.as_f64().and_then(|number| {
                (number.fract() == 0.0 && number >= i64::MIN as f64 && number <= i64::MAX as f64)
                    .then(|| number as i64)
            })
        })
        .or_else(|| {
            value.as_str().and_then(|number| {
                let number = number.trim();
                number.parse::<i64>().ok().or_else(|| {
                    number.parse::<f64>().ok().and_then(|number| {
                        (number.fract() == 0.0
                            && number >= i64::MIN as f64
                            && number <= i64::MAX as f64)
                            .then(|| number as i64)
                    })
                })
            })
        })
}

fn text_field(record: &Value, field: &str) -> Option<String> {
    let value = record.get(field)?;
    value
        .as_str()
        .map(str::to_owned)
        .or_else(|| value.as_number().map(ToString::to_string))
}

fn generate_matched_input(
    input: &Value,
    act_records: &[Value],
    spectrum_records: &[Value],
    schema_root: &Value,
    preferred_schema_name: &str,
) -> Result<(Value, String)> {
    let schemas = schema_root
        .as_object()
        .context("Schema file root must be a JSON object")?;
    let mut candidate_classes = vec![];
    if let Some(class) = preferred_schema_name
        .rsplit('_')
        .next()
        .and_then(|suffix| suffix.parse::<i64>().ok())
    {
        candidate_classes.push(class);
    }
    candidate_classes.extend(schemas.keys().filter_map(|name| {
        name.strip_prefix("prometheus_")
            .and_then(|suffix| suffix.parse::<i64>().ok())
    }));

    let mut match_found = None;
    for class in candidate_classes {
        if let Some(record) = act_records.iter().find(|record| {
            numeric_field(record, "class") == Some(class)
                && text_field(record, "endclass_name").is_some_and(|name| !name.trim().is_empty())
        }) {
            match_found = Some((class, record));
            break;
        }
    }
    if match_found.is_none() {
        match_found = act_records.iter().find_map(|record| {
            let class = numeric_field(record, "class")?;
            if !(1_000..=99_999).contains(&class) {
                return None;
            }
            text_field(record, "endclass_name")
                .filter(|name| !name.trim().is_empty())
                .map(|_| (class, record))
        });
    }
    let (class, act_record) = match_found.with_context(|| {
        let rows_with_class = act_records
            .iter()
            .filter(|record| record.get("class").is_some())
            .count();
        let rows_with_numeric_class = act_records
            .iter()
            .filter(|record| numeric_field(record, "class").is_some())
            .count();
        let rows_with_endclass_name = act_records
            .iter()
            .filter(|record| text_field(record, "endclass_name").is_some())
            .count();
        format!(
            "ACT has no usable class/endclass_name pair (rows with class: {rows_with_class}; numeric class: {rows_with_numeric_class}; endclass_name: {rows_with_endclass_name})"
        )
    })?;
    let topic_name = format!("prometheus_{class}");
    let schema_name = if schemas.contains_key(&topic_name) {
        topic_name.clone()
    } else if schemas.contains_key(preferred_schema_name) {
        preferred_schema_name.to_string()
    } else {
        schemas
            .keys()
            .find(|name| name.starts_with("prometheus_"))
            .cloned()
            .context("Schema file has no prometheus_* entries")?
    };
    let alertname =
        text_field(act_record, "endclass_name").context("Selected ACT row has no endclass_name")?;
    let node_name = spectrum_records
        .iter()
        .find_map(|record| text_field(record, "node_name"))
        .filter(|node| !node.trim().is_empty())
        .context("Spectrum table has no node_name")?;

    let mut matched_input = input.clone();
    let alerts = matched_input
        .get_mut("alerts")
        .and_then(Value::as_array_mut)
        .context("Input JSON must have an alerts array")?;
    let mut alert = alerts
        .first()
        .cloned()
        .context("Input JSON contains no alerts")?;
    let labels = alert
        .get_mut("labels")
        .and_then(Value::as_object_mut)
        .context("First alert must have a labels object")?;
    labels.insert("alertname".into(), json!(alertname));
    labels.insert("instance".into(), json!(node_name));
    labels.remove("oid");
    labels.entry("severity").or_insert_with(|| json!("major"));
    let common_labels = Value::Object(labels.clone());
    alert
        .as_object_mut()
        .context("Alert must be a JSON object")?
        .insert("kafka".into(), json!({"topic_name": topic_name}));

    let annotations = alert
        .get_mut("annotations")
        .and_then(Value::as_object_mut)
        .context("First alert must have an annotations object")?;
    annotations.insert(
        "summary".into(),
        json!(format!("Generated enrichment test for {alertname}")),
    );
    annotations.insert(
        "description".into(),
        json!(format!(
            "Generated sample using ACT class {class} and a Spectrum node"
        )),
    );

    *alerts = vec![alert];
    matched_input["commonLabels"] = common_labels;
    Ok((matched_input, schema_name))
}

async fn process_alert(
    alert: &Value,
    schema_name: &str,
    schema: &Value,
    act_batch: &RecordBatch,
    spectrum_batch: &RecordBatch,
) -> Result<Value> {
    let normalized = normalized_record(
        alert,
        schema
            .get("normalized_schema")
            .context("Selected schema has no normalized_schema")?,
        schema_name,
    )?;
    let normalized_columns = normalized
        .as_object()
        .context("Normalized alert must be a JSON object")?
        .keys()
        .cloned()
        .collect::<HashSet<_>>();
    let normalized_batch = records_to_batch(&[normalized], "normalized alert")?;

    let ctx = SessionContext::new();
    register_batch(&ctx, "normalized_df", &normalized_batch)?;
    register_batch(&ctx, "act_df", act_batch)?;
    register_batch(&ctx, "act_table", act_batch)?;
    register_batch(&ctx, "spectrum_df", spectrum_batch)?;
    register_batch(&ctx, "spectrum_table", spectrum_batch)?;

    let rules = schema
        .get("rules_enrichment")
        .context("Selected schema has no rules_enrichment")?;
    let rule_entries = ordered_entries(rules)?;
    let mut output = Map::new();
    let mut rule_columns = Map::new();
    let mut deferred_rules = Vec::new();

    for (field_name, config) in rule_entries {
        let sql = config.get("sql").and_then(Value::as_str);
        let Some(sql) = sql else {
            output.insert(field_name, Value::Null);
            continue;
        };
        if sql.contains("rules_output") {
            deferred_rules.push((field_name, sql.to_string()));
            continue;
        }

        let value = query_first_value(&ctx, sql).await?;
        let alias = sql_alias(sql)?;
        output.insert(field_name, value.clone());
        if !normalized_columns.contains(alias) {
            rule_columns.insert(alias.to_string(), value);
        }
    }

    let rules_output = Value::Object(rule_columns.clone());
    let rules_batch = records_to_batch(&[rules_output], "rules enrichment")?;
    register_batch(&ctx, "rules_output", &rules_batch)?;

    let has_deferred_rules = !deferred_rules.is_empty();
    for (field_name, sql) in deferred_rules {
        let value = query_first_value(&ctx, &sql).await?;
        let alias = sql_alias(&sql)?;
        output.insert(field_name, value.clone());
        if !normalized_columns.contains(alias) {
            rule_columns.insert(alias.to_string(), value);
        }
    }

    if has_deferred_rules {
        ctx.deregister_table("rules_output")?;
        let rules_batch = records_to_batch(&[Value::Object(rule_columns)], "rules enrichment")?;
        register_batch(&ctx, "rules_output", &rules_batch)?;
    }

    for section_name in ["act_enrichment", "spectrum_enrichment"] {
        let section = schema
            .get(section_name)
            .with_context(|| format!("Selected schema has no {section_name}"))?;
        for (field_name, config) in ordered_entries(section)? {
            let Some(sql) = config.get("sql").and_then(Value::as_str) else {
                output.entry(field_name).or_insert(Value::Null);
                continue;
            };

            let value = query_first_value(&ctx, sql).await?;
            if !value.is_null() || !output.contains_key(&field_name) {
                output.insert(field_name, value);
            }
        }
    }

    complete_netcool_event(&mut output);
    Ok(Value::Object(output))
}

fn complete_netcool_event(output: &mut Map<String, Value>) {
    let node = output.get("Node").cloned().unwrap_or(Value::Null);
    let last_occurrence = output.get("LastOccurrence").cloned().unwrap_or(Value::Null);
    let defaults = [
        ("NetcoolEventAction", json!("insert")),
        ("NodeAlias", node),
        ("Manager", json!("galaxy_es_bus_prometheus")),
        ("Agent", json!("")),
        (
            "StateChange",
            output
                .get("FirstOccurrence")
                .cloned()
                .unwrap_or(Value::Null),
        ),
        ("InternalLast", last_occurrence),
        ("Poll", json!(0)),
        ("Type", json!(0)),
        ("Tally", json!(1)),
        ("ExpireTime", json!(0)),
        ("SuppressEscl", json!(0)),
        ("EndClassStatus", json!("BAU")),
        ("SevIncreaseTime", json!("1970-01-01T00:00:00Z")),
        (
            "OriginalSeverity",
            output.get("Severity").cloned().unwrap_or(Value::Null),
        ),
        ("Location", json!("")),
        ("OwnerUID", json!(0)),
        ("OwnerGID", json!(0)),
        ("Acknowledged", json!(0)),
        ("Service", json!("")),
        ("Serial", json!(0)),
        ("TNRID", json!(10)),
        ("NodeID", Value::Null),
        ("OnTime", json!("1970-01-01T00:00:00Z")),
        ("ParentID", json!("")),
        ("TicketTime", json!("1970-01-01T00:00:00Z")),
        ("TicketPriority", json!(0)),
        ("FlexFlag", json!(0)),
        ("SevIncreaseTimeFlag", json!(0)),
        ("SevIncreaseTime_Flag", json!(0)),
        ("ParentIdentifier", json!("")),
        ("TicketFlag", json!(0)),
        ("TicketStatus", json!(0)),
        ("TicketDescription", json!("")),
        ("NTRID", json!("")),
        ("Own_Time", json!("1970-01-01T01:00:00")),
        ("ScopeID", Value::Null),
        ("QuietPeriod", json!(1200)),
        ("AlertPriority", json!(0)),
        ("Reannounce", json!(0)),
        ("Fleeting", json!(0)),
        ("HighPriority", json!(0)),
        ("ReAnnotated", json!(0)),
        ("ServerName", Value::Null),
        ("ServerSerial", Value::Null),
        ("ChangeRefMWM", Value::Null),
    ];

    for (field, value) in defaults {
        if output.get(field).is_none_or(Value::is_null) {
            output.insert(field.to_string(), value);
        }
    }
}

async fn run() -> Result<()> {
    let project_root = Path::new(env!("CARGO_MANIFEST_DIR"));
    dotenvy::from_path(project_root.join(".env")).context("Failed to load project .env file")?;

    let region = env::var("AWS_DEFAULT_REGION").context("AWS_DEFAULT_REGION is not set")?;
    let table_1 = env::var("DYNAMODB_TABLE_NAME_1").context("DYNAMODB_TABLE_NAME_1 is not set")?;
    let table_2 = env::var("DYNAMODB_TABLE_NAME_2").context("DYNAMODB_TABLE_NAME_2 is not set")?;
    let input_path = project_path("PROMETHEUS_INPUT_FILE", DEFAULT_INPUT_PATH, project_root);
    let input_files = input_json_files(&input_path)?;
    let schema_file = project_path("PROMETHEUS_SCHEMA_FILE", DEFAULT_SCHEMA_FILE, project_root);
    let output_file = project_path("OUTPUT_FILE", DEFAULT_OUTPUT_FILE, project_root);
    let generate_sample = env::args().any(|arg| arg == "--generate-matched-input");

    let inputs = input_files
        .iter()
        .map(|input_file| {
            let contents = fs::read(input_file)
                .with_context(|| format!("Failed to read {}", input_file.display()))?;
            serde_json::from_slice::<Value>(&contents)
                .with_context(|| format!("Invalid JSON in {}", input_file.display()))
        })
        .collect::<Result<Vec<_>>>()?;
    let alerts = alerts_from_inputs(&input_files, &inputs)?;

    let schema_root: Value = serde_json::from_slice(
        &fs::read(&schema_file)
            .with_context(|| format!("Failed to read {}", schema_file.display()))?,
    )
    .with_context(|| format!("Invalid JSON in {}", schema_file.display()))?;
    let schema_name = env::var("PROMETHEUS_SCHEMA_NAME").ok().or_else(|| {
        alerts.iter().find_map(|alert| {
            path_value(alert, "kafka.topic_name")
                .and_then(Value::as_str)
                .filter(|name| schema_root.get(*name).is_some())
                .map(str::to_owned)
        })
    });
    let preferred_schema_name = schema_name.unwrap_or_else(|| "prometheus_7957".into());
    if !schema_root
        .as_object()
        .is_some_and(|schemas| schemas.contains_key(&preferred_schema_name))
    {
        bail!(
            "Preferred schema {preferred_schema_name} is not present in {}",
            schema_file.display()
        );
    }
    let mut loader = aws_config::defaults(BehaviorVersion::latest()).region(Region::new(region));
    if let Ok(endpoint) = env::var("DYNAMODB_ENDPOINT") {
        if !endpoint.is_empty() {
            loader = loader.endpoint_url(endpoint);
        }
    }
    let aws_config = loader.load().await;
    let client = aws_sdk_dynamodb::Client::new(&aws_config);

    println!("Reading DynamoDB tables...");
    let table_1_records = scan_table(&client, &table_1).await?;
    let table_2_records = scan_table(&client, &table_2).await?;
    let table_1_batch = records_to_batch(&table_1_records, &table_1)?;
    let table_2_batch = records_to_batch(&table_2_records, &table_2)?;

    if generate_sample {
        let (matched_input, matched_schema) = generate_matched_input(
            &inputs[0],
            &table_1_records,
            &table_2_records,
            &schema_root,
            &preferred_schema_name,
        )?;
        let matched_input_file = project_path(
            "PROMETHEUS_MATCHED_INPUT_OUTPUT",
            DEFAULT_MATCHED_INPUT_FILE,
            project_root,
        );
        write_json_file(&matched_input_file, &matched_input).with_context(|| {
            format!(
                "Failed to write matched sample input to {}",
                matched_input_file.display()
            )
        })?;
        println!(
            "Generated matched sample for {matched_schema} in {}",
            matched_input_file.display(),
        );
        return Ok(());
    }

    let mut generated = Vec::with_capacity(alerts.len());
    for alert in alerts {
        let alert_schema_name = schema_name_for_alert(alert, &schema_root, &preferred_schema_name);
        let alert_schema = schema_root.get(&alert_schema_name).with_context(|| {
            format!(
                "Schema {alert_schema_name} is not present in {}",
                schema_file.display()
            )
        })?;
        generated.push(
            process_alert(
                alert,
                &alert_schema_name,
                alert_schema,
                &table_1_batch,
                &table_2_batch,
            )
            .await?,
        );
    }

    let generated_count = generated.len();
    write_json_file(&output_file, &Value::Array(generated))?;
    println!(
        "Generated {} Netcool event(s) in {}",
        generated_count,
        output_file.display()
    );

    Ok(())
}

#[tokio::main]
async fn main() {
    if let Err(error) = run().await {
        eprintln!("Error: {error:#}");
        std::process::exit(1);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_input() -> Value {
        json!({
            "alerts": [{
                "status": "firing",
                "labels": {
                    "alertname": "Power Supply Failure",
                    "cluster": "MUM-NET-CL01",
                    "instance": "10.2.0.1:9100",
                    "namespace": "occne-infra",
                    "oid": "1.3.6.1.4.1.323.5.3.891.1.2.102",
                    "severity": "critical"
                },
                "annotations": {
                    "description": "Power Supply Failure detected on node MUM-NET-001",
                    "summary": "Power Supply Failure on MUM-NET-001"
                },
                "startsAt": "2026-12-20T13:03:13.000Z",
                "endsAt": "0001-01-01T00:00:00Z"
            }]
        })
    }

    #[test]
    fn resolves_default_paths_from_project_root() {
        let project_root = Path::new("/example/project");
        assert_eq!(
            project_path("MISSING_INPUT_PATH", "src/input.json", project_root),
            project_root.join("src/input.json")
        );
        assert_eq!(
            project_path("MISSING_INPUT_PATH", DEFAULT_INPUT_PATH, project_root),
            project_root.join("input")
        );
        assert_eq!(
            project_path("MISSING_OUTPUT_PATH", DEFAULT_OUTPUT_FILE, project_root),
            project_root.join("output/Promethus_output.json")
        );
    }

    #[test]
    fn reads_only_json_files_from_input_directories() {
        let unique = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let directory = env::temp_dir().join(format!(
            "dynamo-to-parquet-inputs-{}-{unique}",
            std::process::id()
        ));
        fs::create_dir_all(&directory).unwrap();
        fs::write(directory.join("b.json"), "{}").unwrap();
        fs::write(directory.join("a.JSON"), "{}").unwrap();
        fs::write(directory.join("ignore.csv"), "not json").unwrap();

        assert_eq!(
            input_json_files(&directory).unwrap(),
            vec![directory.join("a.JSON"), directory.join("b.json")]
        );
        assert_eq!(
            input_json_files(&directory.join("b.json")).unwrap(),
            vec![directory.join("b.json")]
        );

        fs::remove_dir_all(directory).unwrap();
    }

    #[test]
    fn combines_alerts_from_multiple_input_json_files() {
        let files = vec![PathBuf::from("first.json"), PathBuf::from("second.json")];
        let inputs = vec![
            json!({"alerts": [{"id": "first"}]}),
            json!({"alerts": [{"id": "second"}, {"id": "third"}]}),
        ];

        let alerts = alerts_from_inputs(&files, &inputs).unwrap();

        assert_eq!(
            alerts
                .iter()
                .map(|alert| alert["id"].as_str().unwrap())
                .collect::<Vec<_>>(),
            ["first", "second", "third"]
        );
    }

    #[test]
    fn normalizes_display_style_dynamodb_column_names() {
        assert_eq!(normalize_column_name("Endclass Name"), "endclass_name");
        assert_eq!(normalize_column_name("Flag Alarm Bis"), "flag_alarm_bis");
        assert_eq!(normalize_column_name("Node_Name"), "node_name");
    }

    #[test]
    fn normalizes_yes_no_flag_values_for_numeric_enrichment_sql() {
        assert_eq!(normalize_column_value("flag_alarm_bis", json!("N")), 0);
        assert_eq!(normalize_column_value("flag_group", json!("Y")), 1);
        assert_eq!(
            normalize_column_value("flag_group", json!("other")),
            "other"
        );
    }

    #[test]
    fn normalizes_nested_alert_fields_and_uses_schema_topic_fallback() {
        let alert = json!({
            "status": "firing",
            "labels": {"alertname": "CPU_LOAD_HIGH", "severity": "major"},
            "annotations": {"summary": "CPU is high"},
            "startsAt": "2023-04-03T08:18:00Z",
            "endsAt": "0001-01-01T00:00:00Z"
        });
        let schema = json!({
            "labels.alertname": {"col_n": "alertname"},
            "labels.severity": {"col_n": "severity"},
            "annotations.summary": {"col_n": "summary_annotation"},
            "kafka.topic_name": {"col_n": "kafka_topic"}
        });

        let normalized = normalized_record(&alert, &schema, "prometheus_7957").unwrap();

        assert_eq!(normalized["alertname"], "CPU_LOAD_HIGH");
        assert_eq!(normalized["severity"], "major");
        assert_eq!(normalized["summary_annotation"], "CPU is high");
        assert_eq!(normalized["kafka_topic"], "prometheus_7957");
    }

    #[tokio::test]
    async fn applies_schema_sql_and_dynamodb_enrichment_rows() {
        let input = sample_input();
        let schema_root: Value =
            serde_json::from_str(include_str!("Promethus_schema.json")).unwrap();
        let schema = &schema_root["prometheus_7957"];
        let act_item = HashMap::from([
            ("Class".into(), AttributeValue::N("891".into())),
            ("Subclass".into(), AttributeValue::N("11".into())),
            ("Subclass Name".into(), AttributeValue::S("Hardware".into())),
            ("Endclass".into(), AttributeValue::N("102".into())),
            (
                "Endclass Name".into(),
                AttributeValue::S("Power Supply Failure".into()),
            ),
            ("Flag Alarm Bis".into(), AttributeValue::S("Y".into())),
            (
                "Flag Group".into(),
                AttributeValue::S("PERFORMANCE_GRP".into()),
            ),
        ]);
        let spectrum_item = HashMap::from([
            ("Node Name".into(), AttributeValue::S("MUM-NET-001".into())),
            ("IP Address".into(), AttributeValue::S("10.2.0.1".into())),
            ("Node Type".into(), AttributeValue::S("Probe".into())),
            ("Manufacturer".into(), AttributeValue::S("NETSCOUT".into())),
            ("Build Stage".into(), AttributeValue::S("Live".into())),
            ("Node ID".into(), AttributeValue::S("ND00001".into())),
            (
                "Location Desc".into(),
                AttributeValue::S("Mumbai data center".into()),
            ),
            (
                "Network Type".into(),
                AttributeValue::S("Monitoring".into()),
            ),
        ]);
        let act_records = [dynamodb_item(&act_item).unwrap()];
        let spectrum_records = [dynamodb_item(&spectrum_item).unwrap()];
        let act_batch = records_to_batch(&act_records, "test ACT table").unwrap();
        let spectrum_batch = records_to_batch(&spectrum_records, "test Spectrum table").unwrap();

        let alert = input["alerts"].as_array().unwrap().first().unwrap();
        let event = process_alert(
            alert,
            "prometheus_7957",
            schema,
            &act_batch,
            &spectrum_batch,
        )
        .await
        .unwrap();
        assert_eq!(event["Class"].as_i64(), class_from_oid(alert));
        assert_eq!(event["AlertGroup"], alert["labels"]["alertname"]);
        assert_eq!(event["Class"], 891);
        assert_eq!(event["Severity"], 5);
        assert_eq!(event["AlertGroup"], "Power Supply Failure");
        assert_eq!(event["Node"], "MUM-NET-001");
        assert_eq!(event["SubClass"], "891011");
        assert_eq!(event["EndClass"], "891011102");
        assert_eq!(event["SubClass_Name"], "891011 Hardware");
        assert_eq!(event["EndClass_Name"], "891011102 Power Supply Failure");
        assert_eq!(event["IP_Address"], "10.2.0.1");
        assert_eq!(event["FlagAlarmBIS"], 1);
        assert_eq!(event["FlagGroup"], "PERFORMANCE_GRP");
        assert_eq!(event["NodeBiSStatus"], "Live");
        assert_eq!(event["NodeID"], "ND00001");
        assert_eq!(event["Location"], "Mumbai data center");
        assert_eq!(event["NodeSubSystem"], "Monitoring");
        assert_eq!(event["NodeType"], "Probe");
        assert_eq!(event["Vendor"], "NETSCOUT");
        assert_eq!(event["SpectrumNodeID"], "ND00001");
        assert_eq!(event["EndClassStatus"], "BAU");
        assert_eq!(event["Service"], "");
        assert_eq!(event["NetcoolEventAction"], "insert");
        assert_eq!(event["NodeAlias"], "MUM-NET-001");
        assert_eq!(event["Manager"], "galaxy_es_bus_prometheus");
        assert_eq!(event["InternalLast"], event["LastOccurrence"]);
        assert_eq!(event["Tally"], 1);
        for field in [
            "NodeAlias",
            "Manager",
            "Agent",
            "InternalLast",
            "Poll",
            "Type",
            "Location",
            "OwnerUID",
            "OwnerGID",
            "Acknowledged",
            "Service",
            "Serial",
            "TNRID",
            "NodeID",
            "OnTime",
            "ParentID",
            "TicketTime",
            "TicketPriority",
            "FlexFlag",
            "SevIncreaseTimeFlag",
            "ParentIdentifier",
            "TicketFlag",
            "TicketStatus",
            "TicketDescription",
            "NTRID",
            "Own_Time",
            "ScopeID",
            "QuietPeriod",
            "AlertPriority",
            "Reannounce",
            "SevIncreaseTime_Flag",
            "Fleeting",
            "HighPriority",
            "ReAnnotated",
            "ServerName",
            "ServerSerial",
            "ChangeRefMWM",
        ] {
            assert!(event.get(field).is_some(), "{field} should be present");
        }
        assert_eq!(event["NTRID"], "");
        assert_eq!(event["Own_Time"], "1970-01-01T01:00:00");
        assert_eq!(event["SevIncreaseTime_Flag"], 0);
        assert_eq!(event["ReAnnotated"], 0);
        for field in [
            "SubClass",
            "EndClass",
            "SubClass_Name",
            "EndClass_Name",
            "FlagAlarmBIS",
            "FlagGroup",
            "NodeType",
            "Vendor",
            "NodeBiSStatus",
            "SpectrumNodeID",
        ] {
            assert!(!event[field].is_null(), "{field} should be enriched");
        }
        assert!(
            event["Identifier"]
                .as_str()
                .unwrap()
                .contains("Prometheus Alert Manager")
        );
    }

    #[test]
    fn selects_schema_dynamically_by_kafka_topic_or_oid() {
        let schema_root: Value =
            serde_json::from_str(include_str!("Promethus_schema.json")).unwrap();
        let kafka_alert = json!({
            "kafka": {"topic_name": "prometheus_7983"},
            "labels": {"oid": "1.3.6.1.4.1.323.5.3.891.1.2.102"}
        });
        assert_eq!(
            schema_name_for_alert(&kafka_alert, &schema_root, "prometheus_7957"),
            "prometheus_7983"
        );

        let oid_schema_alert = json!({
            "labels": {"oid": "1.3.6.1.4.1.323.5.3.7955.1.2.102"}
        });
        assert_eq!(
            schema_name_for_alert(&oid_schema_alert, &schema_root, "prometheus_7957"),
            "prometheus_7955"
        );

        let unknown_class_alert = json!({
            "labels": {
                "alertname": "unknown class",
                "severity": "major",
                "oid": "1.3.6.1.4.1.323.5.3.1009.1.2.102"
            },
            "status": "firing",
            "startsAt": "2026-12-22T00:00:00Z",
            "endsAt": "2026-12-23T00:00:00Z"
        });
        assert_eq!(
            schema_name_for_alert(&unknown_class_alert, &schema_root, "prometheus_7957"),
            "prometheus_7957"
        );
        let normalized = normalized_record(
            &unknown_class_alert,
            &schema_root["prometheus_7957"]["normalized_schema"],
            "prometheus_7957",
        )
        .unwrap();
        assert_eq!(normalized["kafka_topic"], "prometheus_1009");
    }

    #[test]
    fn generates_one_alert_that_matches_act_and_spectrum_lookups() {
        let input = sample_input();
        let schema_root: Value =
            serde_json::from_str(include_str!("Promethus_schema.json")).unwrap();
        let act_records = [json!({"class": 7957, "endclass_name": "MATCHED_ALERT"})];
        let spectrum_records = [json!({"node_name": "matched-node"})];

        let (matched, schema_name) = generate_matched_input(
            &input,
            &act_records,
            &spectrum_records,
            &schema_root,
            "prometheus_7957",
        )
        .unwrap();

        assert_eq!(schema_name, "prometheus_7957");
        assert_eq!(matched["alerts"].as_array().unwrap().len(), 1);
        assert_eq!(matched["alerts"][0]["labels"]["alertname"], "MATCHED_ALERT");
        assert_eq!(matched["alerts"][0]["labels"]["instance"], "matched-node");
        assert_eq!(
            matched["alerts"][0]["kafka"]["topic_name"],
            "prometheus_7957"
        );
        assert!(matched["alerts"][0]["labels"].get("oid").is_none());
    }

    #[test]
    fn generates_topic_from_an_act_class_without_a_named_schema() {
        let input = sample_input();
        let schema_root: Value =
            serde_json::from_str(include_str!("Promethus_schema.json")).unwrap();
        let act_records = [json!({"class": 1234, "endclass_name": "MATCHED_ALERT"})];
        let spectrum_records = [json!({"node_name": "matched-node"})];

        let (matched, schema_name) = generate_matched_input(
            &input,
            &act_records,
            &spectrum_records,
            &schema_root,
            "prometheus_7957",
        )
        .unwrap();

        assert_eq!(schema_name, "prometheus_7957");
        assert_eq!(
            matched["alerts"][0]["kafka"]["topic_name"],
            "prometheus_1234"
        );
    }
}
