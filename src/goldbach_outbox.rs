//! Ordinary v1 transitions. Explicit manual retry and late receipt recovery
//! require separate evidence checks and are outside this graph.

pub fn outbox_transition<'a>(from: &str, to: &'a str) -> Option<&'a str> {
    let allowed = match from {
        "PENDING" => matches!(to, "DISPATCHING" | "FAILED_RETRYABLE" | "FAILED_TERMINAL"),
        "DISPATCHING" => matches!(
            to,
            "REMOTE_ACCEPTED" | "FAILED_RETRYABLE" | "FAILED_TERMINAL"
        ),
        "REMOTE_ACCEPTED" => matches!(to, "RECONCILED" | "FAILED_TERMINAL"),
        "FAILED_RETRYABLE" => matches!(to, "DISPATCHING" | "REMOTE_ACCEPTED" | "FAILED_TERMINAL"),
        _ => false,
    };
    allowed.then_some(to)
}

pub fn gateway_transition<'a>(from: Option<&str>, to: &'a str) -> Option<&'a str> {
    let allowed = match from {
        None => to == "claiming",
        Some("claiming") => matches!(to, "claiming" | "claimed" | "blocked" | "error"),
        Some("claimed" | "rejected") => {
            from == Some(to)
                || matches!(
                    to,
                    "submitting" | "expired" | "released" | "blocked" | "error"
                )
        }
        Some("submitting" | "submitted" | "checking" | "kernel_verified") => {
            let stages = ["submitting", "submitted", "checking", "kernel_verified"];
            let start = stages.iter().position(|s| Some(*s) == from)?;
            stages[start..].contains(&to)
                || matches!(
                    to,
                    "accepted" | "rejected" | "expired" | "released" | "blocked" | "error"
                )
        }
        Some("expired") => matches!(to, "expired" | "claiming"),
        Some("blocked") => matches!(
            to,
            "blocked"
                | "claiming"
                | "claimed"
                | "submitting"
                | "submitted"
                | "checking"
                | "kernel_verified"
                | "rejected"
        ),
        Some("accepted" | "released" | "error") => from == Some(to),
        _ => false,
    };
    allowed.then_some(to)
}
