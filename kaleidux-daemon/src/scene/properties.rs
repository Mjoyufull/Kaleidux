//! Validates Workshop project values and resolves author bindings at load time.

use anyhow::{Result, ensure};
use serde_json::{Map, Value};

pub(super) type Properties = Map<String, Value>;

pub(super) fn resolve_project(project: &Value, overrides: Properties) -> Result<Properties> {
    let mut values: Properties = project["general"]["properties"]
        .as_object()
        .into_iter()
        .flatten()
        .filter_map(|(name, definition)| {
            definition
                .get("value")
                .map(|value| (name.clone(), value.clone()))
        })
        .collect();
    for (name, value) in overrides {
        let Some(authored) = values.get_mut(&name) else {
            anyhow::bail!("Unknown Workshop property {name:?}");
        };
        ensure!(
            (authored.is_number() && value.is_number())
                || (authored.is_boolean() && value.is_boolean())
                || (authored.is_string() && value.is_string())
                || (authored.is_array() && value.is_array()),
            "Wrong value type for Workshop property {name:?}"
        );
        *authored = value;
    }
    Ok(values)
}

pub(super) fn resolve<'a>(value: &'a Value, properties: &'a Properties) -> &'a Value {
    if let Some(binding) = value.get("user") {
        let name = binding.as_str().or_else(|| binding.get("name")?.as_str());
        if binding.get("condition").is_none()
            && let Some(resolved) = name.and_then(|name| properties.get(name))
        {
            return resolved;
        }
    }
    value.get("value").unwrap_or(value)
}

pub(super) fn visible(value: &Value, properties: &Properties) -> bool {
    let binding = &value["user"];
    if let Some(condition) = binding["condition"].as_str()
        && let Some(actual) = binding["name"]
            .as_str()
            .and_then(|name| properties.get(name))
    {
        if let Some(expected) = condition.strip_prefix("!=") {
            return !matches_value(actual, expected);
        }
        if !condition.contains(['>', '<', '&', '|']) {
            return matches_value(actual, condition.trim_start_matches('='));
        }
    }
    resolve(value, properties).as_bool().unwrap_or(true)
}

fn matches_value(actual: &Value, expected: &str) -> bool {
    let expected = expected.trim();
    actual.as_str().map_or_else(
        || {
            serde_json::from_str::<Value>(expected).is_ok_and(|value| {
                value == *actual
                    || value
                        .as_f64()
                        .zip(actual.as_f64())
                        .is_some_and(|(a, b)| a == b)
            })
        },
        |value| value == expected.trim_matches('"'),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn project_values_override_bindings_with_the_declared_type() {
        let project = serde_json::json!({
            "general": {"properties": {"glow": {"value": true}, "mode": {"value": "plain"}}}
        });
        let overrides = serde_json::json!({"glow": false})
            .as_object()
            .unwrap()
            .clone();
        let values = resolve_project(&project, overrides).unwrap();
        assert!(!visible(
            &serde_json::json!({"value": true, "user": "glow"}),
            &values
        ));
        assert!(visible(
            &serde_json::json!({"value": false, "user": {"name": "mode", "condition": "plain"}}),
            &values
        ));
        assert!(
            resolve_project(
                &project,
                serde_json::json!({"glow": "false"})
                    .as_object()
                    .unwrap()
                    .clone()
            )
            .is_err()
        );
    }
}
