//! Operation state transitions.
//!
//! The CRD keeps its string contract (`status.operation.type`/`phase`); the
//! enums below are the internal, typed view of that contract. Unknown values
//! round-trip through `Other`, so a status written by another version is
//! never silently rewritten.

use k8s_openapi::apimachinery::pkg::apis::meta::v1::Time;
use zk_api::OperationStatus;

/// The operation kinds this controller starts. `Unset` is the empty wire
/// value; `Other` preserves values this build does not recognize.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum OperationKind {
    Unset,
    None,
    ScaleUp,
    ScaleDown,
    Upgrade,
    Other(String),
}

impl OperationKind {
    pub fn parse(value: &str) -> Self {
        match value {
            "" => Self::Unset,
            "None" => Self::None,
            "ScaleUp" => Self::ScaleUp,
            "ScaleDown" => Self::ScaleDown,
            "Upgrade" => Self::Upgrade,
            other => Self::Other(other.into()),
        }
    }

    pub fn as_str(&self) -> &str {
        match self {
            Self::Unset => "",
            Self::None => "None",
            Self::ScaleUp => "ScaleUp",
            Self::ScaleDown => "ScaleDown",
            Self::Upgrade => "Upgrade",
            Self::Other(value) => value,
        }
    }

    pub fn is_membership(&self) -> bool {
        matches!(self, Self::ScaleUp | Self::ScaleDown)
    }
}

/// The operation phases this controller writes. `Unset` is the empty wire
/// value; `Other` preserves values this build does not recognize.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum OperationPhase {
    Unset,
    None,
    Planning,
    Reconfiguring,
    Scaling,
    Rolling,
    WaitingForApproval,
    Completed,
    Failed,
    Other(String),
}

impl OperationPhase {
    pub fn parse(value: &str) -> Self {
        match value {
            "" => Self::Unset,
            "None" => Self::None,
            "Planning" => Self::Planning,
            "Reconfiguring" => Self::Reconfiguring,
            "Scaling" => Self::Scaling,
            "Rolling" => Self::Rolling,
            "WaitingForApproval" => Self::WaitingForApproval,
            "Completed" => Self::Completed,
            "Failed" => Self::Failed,
            other => Self::Other(other.into()),
        }
    }

    pub fn as_str(&self) -> &str {
        match self {
            Self::Unset => "",
            Self::None => "None",
            Self::Planning => "Planning",
            Self::Reconfiguring => "Reconfiguring",
            Self::Scaling => "Scaling",
            Self::Rolling => "Rolling",
            Self::WaitingForApproval => "WaitingForApproval",
            Self::Completed => "Completed",
            Self::Failed => "Failed",
            Self::Other(value) => value,
        }
    }

    /// An operation is active until it settles, fails, or was never started.
    pub fn is_active(&self) -> bool {
        !matches!(
            self,
            Self::Unset | Self::None | Self::Completed | Self::Failed
        )
    }

    pub fn is_terminal(&self) -> bool {
        matches!(self, Self::Completed | Self::Failed)
    }
}

pub fn operation_active(operation: &OperationStatus) -> bool {
    OperationPhase::parse(&operation.phase).is_active()
}

pub fn normalize_operation(mut operation: OperationStatus) -> OperationStatus {
    if OperationKind::parse(&operation.type_) == OperationKind::Unset {
        operation.type_ = OperationKind::None.as_str().into();
    }
    if OperationPhase::parse(&operation.phase) == OperationPhase::Unset {
        operation.phase = OperationPhase::None.as_str().into();
    }
    operation
}

pub fn start_operation(
    mut operation: OperationStatus,
    kind: &str,
    phase: &str,
    message: String,
    now: &Time,
) -> OperationStatus {
    let kind = OperationKind::parse(kind);
    let phase = OperationPhase::parse(phase);
    if OperationKind::parse(&operation.type_) != kind
        || matches!(
            OperationPhase::parse(&operation.phase),
            OperationPhase::Completed | OperationPhase::Failed | OperationPhase::None
        )
    {
        operation.started_at = Some(now.clone());
        operation.completed_at = None;
        operation.progress.clear();
        operation.plan_hash.clear();
    }
    operation.type_ = kind.as_str().into();
    operation.phase = phase.as_str().into();
    operation.message = message;
    operation
}

pub fn wait_operation(
    mut operation: OperationStatus,
    message: String,
    now: &Time,
) -> OperationStatus {
    if operation_active(&operation) {
        operation.message = message;
        return operation;
    }
    start_operation(
        operation,
        OperationKind::None.as_str(),
        OperationPhase::Planning.as_str(),
        message,
        now,
    )
}

pub fn completed_operation(
    mut operation: OperationStatus,
    message: String,
    now: &Time,
) -> OperationStatus {
    if OperationPhase::parse(&operation.phase) != OperationPhase::Completed
        || operation.message != message
    {
        operation.phase = OperationPhase::Completed.as_str().into();
        operation.message = message;
        operation.completed_at = Some(now.clone());
    }
    operation
}

pub fn failed_operation(
    mut operation: OperationStatus,
    message: String,
    now: &Time,
) -> OperationStatus {
    if OperationPhase::parse(&operation.phase) != OperationPhase::Failed
        || operation.message != message
    {
        operation.phase = OperationPhase::Failed.as_str().into();
        operation.message = message;
        operation.completed_at = Some(now.clone());
    }
    operation
}

pub fn settle_operation(mut operation: OperationStatus, now: &Time) -> OperationStatus {
    match OperationPhase::parse(&operation.phase) {
        OperationPhase::Unset | OperationPhase::None | OperationPhase::Completed => {
            return operation;
        }
        OperationPhase::Failed if operation.message.is_empty() => {
            operation.message = "recovered from previous failure".into()
        }
        OperationPhase::Failed => {
            operation.message = format!("recovered from previous failure: {}", operation.message)
        }
        _ if operation.message.is_empty() => operation.message = "operation completed".into(),
        _ => {}
    }
    operation.phase = OperationPhase::Completed.as_str().into();
    operation.completed_at = Some(now.clone());
    operation
}
