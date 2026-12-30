use super::ReportOutcome;
use crate::cutover_store::StoreError;
use serde_json::Value;

/// Parse a distributions response body. Missing/unknown/non-integer fields are errors.
pub fn parse_report_response(body: &Value) -> Result<ReportOutcome, StoreError> {
    let status = body
        .get("status")
        .and_then(Value::as_str)
        .ok_or_else(|| StoreError::Decode("missing report status".into()))?;
    match status {
        "pending" => Ok(ReportOutcome::Pending),
        "no_credit" => {
            if let Some(awards) = body.get("awards") {
                match awards {
                    Value::Array(items) if items.is_empty() => {}
                    _ => {
                        return Err(StoreError::Decode(
                            "no_credit response carries awards".into(),
                        ))
                    }
                }
            }
            Ok(ReportOutcome::NoCredit)
        }
        "posted" => {
            let awards = body
                .get("awards")
                .and_then(Value::as_array)
                .ok_or_else(|| StoreError::Decode("posted without awards".into()))?;
            let mut parsed = Vec::with_capacity(awards.len());
            for award in awards {
                let uid = award
                    .get("uid")
                    .and_then(Value::as_u64)
                    .ok_or_else(|| StoreError::Decode("award without uid".into()))?;
                let points = award
                    .get("points")
                    .and_then(Value::as_u64)
                    .ok_or_else(|| StoreError::Decode("award without integer points".into()))?;
                parsed.push((uid, points));
            }
            Ok(ReportOutcome::Posted { awards: parsed })
        }
        "reversed" => Ok(ReportOutcome::Reversed),
        other => Err(StoreError::Decode(format!("unknown report status {other}"))),
    }
}
