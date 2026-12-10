//! Typed readers for the connector's JSON options.

use super::*;

pub(super) fn bool_option(
    options: &std::collections::HashMap<String, Value>,
    key: &str,
) -> Result<Option<bool>, ConnectorError> {
    let Some(v) = options.get(key) else {
        return Ok(None);
    };
    v.as_bool().map(Some).ok_or_else(|| {
        ConnectorError::Config(format!("sources.<name>.{key} must be a bool, got {v}"))
    })
}

pub(super) fn string_option(
    options: &std::collections::HashMap<String, Value>,
    key: &str,
) -> Result<Option<String>, ConnectorError> {
    let Some(v) = options.get(key) else {
        return Ok(None);
    };
    v.as_str().map(str::to_string).map(Some).ok_or_else(|| {
        ConnectorError::Config(format!("sources.<name>.{key} must be a string, got {v}"))
    })
}

pub(super) fn non_negative_f64_option(
    options: &std::collections::HashMap<String, Value>,
    key: &str,
) -> Result<Option<f64>, ConnectorError> {
    let Some(v) = options.get(key) else {
        return Ok(None);
    };
    let n = v.as_f64().ok_or_else(|| {
        ConnectorError::Config(format!("sources.<name>.{key} must be a number, got {v}"))
    })?;
    if n < 0.0 {
        return Err(ConnectorError::Config(format!(
            "sources.<name>.{key} must be >= 0, got {n}"
        )));
    }
    Ok(Some(n))
}

pub(super) fn min_u32_option(
    options: &std::collections::HashMap<String, Value>,
    key: &str,
    min: u32,
) -> Result<Option<u32>, ConnectorError> {
    let Some(v) = options.get(key) else {
        return Ok(None);
    };
    let n = v.as_u64().ok_or_else(|| {
        ConnectorError::Config(format!(
            "sources.<name>.{key} must be a positive integer, got {v}"
        ))
    })?;
    if n < min as u64 {
        return Err(ConnectorError::Config(format!(
            "sources.<name>.{key} must be >= {min}, got {n}"
        )));
    }
    u32::try_from(n)
        .map(Some)
        .map_err(|_| ConnectorError::Config(format!("sources.<name>.{key} is too large, got {n}")))
}

pub(super) fn string_array_option(
    options: &std::collections::HashMap<String, Value>,
    key: &str,
) -> Result<Option<Vec<String>>, ConnectorError> {
    let Some(v) = options.get(key) else {
        return Ok(None);
    };
    let arr = v.as_array().ok_or_else(|| {
        ConnectorError::Config(format!(
            "sources.<name>.{key} must be an array of strings, got {v}"
        ))
    })?;
    let strings = arr
        .iter()
        .map(|entry| {
            entry.as_str().map(str::to_string).ok_or_else(|| {
                ConnectorError::Config(format!(
                    "sources.<name>.{key} entries must be strings, got {entry}"
                ))
            })
        })
        .collect::<Result<Vec<_>, _>>()?;
    Ok(Some(strings))
}
