use super::{Detail, ExternalState};
use serde_json::Value;

impl Detail {
    pub fn parse(expected: &str, raw: &Value) -> Option<Self> {
        if expected.len() > 200
            || !crate::is_goldbach_gap_id(expected)
            || raw["id"].as_str() != Some(expected)
        {
            return None;
        }
        let module = match raw["module"].as_str().filter(|s| !s.is_empty()) {
            Some(value) => value.to_owned(),
            None => {
                let file = raw["file"].as_str()?;
                let file = file.strip_prefix("lean/").unwrap_or(file);
                file.strip_suffix(".lean").unwrap_or(file).replace('/', ".")
            }
        };
        let mut statement = String::new();
        let mut chars = raw["statement"].as_str()?.chars().peekable();
        while let Some(c) = chars.next() {
            statement.push(c);
            if (c.is_ascii_alphanumeric() || c == '_') && chars.next_if_eq(&'%').is_some() {
                statement.push_str(" % ");
                while chars.next_if(|v| matches!(v, ' ' | '\t')).is_some() {}
            }
        }
        let statement = statement.trim().replace("\r\n", "\n");
        if module.is_empty() || statement.is_empty() {
            return None;
        }
        let state = ExternalState::parse(raw)?;
        Some(Self {
            task_id: expected.into(),
            module,
            statement,
            state,
        })
    }
}

impl ExternalState {
    pub(crate) fn blocks_listing(&self) -> bool {
        matches!(
            self,
            Self::Solved | Self::Grace | Self::Review | Self::ClosedClaims
        )
    }

    /// Parse the common verdict fields of catalogue entries and detailed responses.
    pub fn parse(raw: &Value) -> Option<Self> {
        raw.as_object()?;
        let status = match &raw["status"] {
            Value::Null => String::new(),
            v => v.as_str()?.trim().to_ascii_lowercase(),
        };
        for key in [
            "proved",
            "resolved",
            "grace_period",
            "answer_review",
            "claims_closed",
        ] {
            if !raw[key].is_null() && !raw[key].is_boolean() {
                return None;
            }
        }
        // Live upstream `/api/task` returns `refutation` as either `null`, a
        // boolean, or a rich object `{"status": "verified", ...}`.
        let (refutation_verified, refutation_pending) = match &raw["refutation"] {
            Value::Null | Value::Bool(false) => (false, false),
            Value::Bool(true) => (true, false),
            Value::Object(obj) if obj.is_empty() => (false, false),
            Value::Object(obj) => {
                let verified = obj.get("status").and_then(Value::as_str).is_some_and(|s| {
                    matches!(
                        s.trim().to_ascii_lowercase().as_str(),
                        "verified" | "accepted" | "proved"
                    )
                });
                (verified, !verified)
            }
            _ => return None,
        };
        let state = if raw["proved"] == true
            || raw["resolved"] == true
            || refutation_verified
            || matches!(
                status.as_str(),
                "proved" | "resolved" | "closed" | "refuted"
            ) {
            ExternalState::Solved
        } else if raw["grace_period"] == true || status == "grace_period" {
            ExternalState::Grace
        } else if raw["answer_review"] == true || status == "answer_review" {
            ExternalState::Review
        } else if raw["claims_closed"] == true {
            ExternalState::ClosedClaims
        } else if refutation_pending {
            ExternalState::Unknown
        } else if status == "open" || (status.is_empty() && raw["proved"] == false) {
            ExternalState::Open
        } else {
            ExternalState::Unknown
        };
        Some(state)
    }
}
