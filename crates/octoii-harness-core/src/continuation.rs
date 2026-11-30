use std::path::PathBuf;

use serde::{Deserialize, Serialize};

use crate::{AccountStatus, ContinuationOperation, HarnessCapabilities};

/// Provider handles are valid only for their original driver, account and owning host.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ContinuationIdentity {
    pub driver: String,
    pub account_instance: String,
    pub owning_host: String,
    pub provider_handle: String,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct HarnessConfiguration {
    pub model: Option<String>,
    pub permission_mode: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", content = "path", rename_all = "snake_case")]
pub enum CwdBinding {
    Independent,
    Indexed(PathBuf),
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ContinuationBinding {
    pub identity: ContinuationIdentity,
    pub configuration: HarnessConfiguration,
    pub placement: CwdBinding,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ContinuationRequest {
    pub driver: String,
    pub account_instance: String,
    pub owning_host: String,
    pub configuration: HarnessConfiguration,
    pub placement: CwdBinding,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ContinuationAuthority {
    Authorized,
    Denied,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SessionStatus {
    Live,
    Stopped,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HandleVerification {
    Verified,
    Unverified,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SwitchAcceptance {
    Accepted,
    Unavailable,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HandoffAvailability {
    Available,
    Missing,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ContinuationContext {
    pub authority: ContinuationAuthority,
    pub account: AccountStatus,
    pub session: SessionStatus,
    pub handle: HandleVerification,
    pub switch: SwitchAcceptance,
    pub handoff: HandoffAvailability,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ContinuationPlan {
    Reuse,
    SwitchInSession,
    RestartAndResume,
    CreateWithHandoff,
    Reject(ContinuationRejection),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ContinuationRejection {
    AuthorityDenied,
    AccountUnavailable(AccountStatus),
    PermissionModeUnavailable,
    HandoffMissing,
    UnverifiedHandle,
    ResumeUnavailable,
}

/// Plans a continuation using the target adapter's effective capabilities and the host's
/// authority, account and identity checks.
pub fn plan_continuation(
    binding: &ContinuationBinding,
    request: &ContinuationRequest,
    capabilities: &HarnessCapabilities,
    context: ContinuationContext,
) -> ContinuationPlan {
    use ContinuationPlan::{CreateWithHandoff, Reject, RestartAndResume, Reuse, SwitchInSession};
    use ContinuationRejection::{
        AccountUnavailable, AuthorityDenied, HandoffMissing, PermissionModeUnavailable,
        ResumeUnavailable, UnverifiedHandle,
    };

    if context.authority == ContinuationAuthority::Denied {
        return Reject(AuthorityDenied);
    }
    if context.account != AccountStatus::Ready {
        return Reject(AccountUnavailable(context.account));
    }
    if let Some(mode) = &request.configuration.permission_mode
        && !capabilities.permission_modes.contains(mode)
    {
        return Reject(PermissionModeUnavailable);
    }

    let identity = &binding.identity;
    if identity.driver != request.driver
        || identity.account_instance != request.account_instance
        || identity.owning_host != request.owning_host
        || binding.placement != request.placement
    {
        return match context.handoff {
            HandoffAvailability::Available => CreateWithHandoff,
            HandoffAvailability::Missing => Reject(HandoffMissing),
        };
    }

    if context.handle != HandleVerification::Verified || identity.provider_handle.is_empty() {
        return Reject(UnverifiedHandle);
    }

    let model_changed = binding.configuration.model != request.configuration.model;
    let mode_changed =
        binding.configuration.permission_mode != request.configuration.permission_mode;
    let available = &capabilities.continuation;
    if context.session == SessionStatus::Live {
        if !model_changed && !mode_changed {
            return Reuse;
        }
        if context.switch == SwitchAcceptance::Accepted
            && (!model_changed || available.contains(&ContinuationOperation::SwitchModel))
            && (!mode_changed || available.contains(&ContinuationOperation::SwitchPermissionMode))
        {
            return SwitchInSession;
        }
    }

    if available.contains(&ContinuationOperation::Resume) {
        RestartAndResume
    } else {
        Reject(ResumeUnavailable)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fixture() -> (
        ContinuationBinding,
        ContinuationRequest,
        HarnessCapabilities,
        ContinuationContext,
    ) {
        let placement = CwdBinding::Indexed("/checkout".into());
        let identity = ContinuationIdentity {
            driver: "provider".into(),
            account_instance: "account".into(),
            owning_host: "host".into(),
            provider_handle: "provider-session".into(),
        };
        let configuration = HarnessConfiguration {
            model: Some("model-a".into()),
            permission_mode: Some("ask".into()),
        };
        (
            ContinuationBinding {
                identity: identity.clone(),
                configuration: configuration.clone(),
                placement: placement.clone(),
            },
            ContinuationRequest {
                driver: identity.driver,
                account_instance: identity.account_instance,
                owning_host: identity.owning_host,
                configuration,
                placement,
            },
            HarnessCapabilities {
                permission_modes: ["ask".into(), "restricted".into()].into(),
                continuation: [
                    ContinuationOperation::Resume,
                    ContinuationOperation::SwitchModel,
                ]
                .into(),
                ..Default::default()
            },
            ContinuationContext {
                authority: ContinuationAuthority::Authorized,
                account: AccountStatus::Ready,
                session: SessionStatus::Live,
                handle: HandleVerification::Verified,
                switch: SwitchAcceptance::Accepted,
                handoff: HandoffAvailability::Available,
            },
        )
    }

    #[test]
    fn plans_reuse_switch_restart_and_handoff() {
        let (binding, mut request, capabilities, mut context) = fixture();
        assert_eq!(
            plan_continuation(&binding, &request, &capabilities, context),
            ContinuationPlan::Reuse
        );
        request.configuration.model = Some("model-b".into());
        assert_eq!(
            plan_continuation(&binding, &request, &capabilities, context),
            ContinuationPlan::SwitchInSession
        );
        request.configuration.permission_mode = Some("restricted".into());
        assert_eq!(
            plan_continuation(&binding, &request, &capabilities, context),
            ContinuationPlan::RestartAndResume
        );
        context.session = SessionStatus::Stopped;
        for destination in [
            ContinuationRequest {
                driver: "other".into(),
                ..request.clone()
            },
            ContinuationRequest {
                account_instance: "other".into(),
                ..request.clone()
            },
            ContinuationRequest {
                owning_host: "other".into(),
                ..request.clone()
            },
            ContinuationRequest {
                placement: CwdBinding::Indexed("/moved".into()),
                ..request.clone()
            },
        ] {
            assert_eq!(
                plan_continuation(&binding, &destination, &capabilities, context),
                ContinuationPlan::CreateWithHandoff
            );
        }
    }

    #[test]
    fn rejects_unavailable_authority_accounts_permissions_and_identity() {
        let (binding, mut request, mut capabilities, context) = fixture();
        let check = |context, reason| {
            assert_eq!(
                plan_continuation(&binding, &request, &capabilities, context),
                ContinuationPlan::Reject(reason)
            );
        };
        check(
            ContinuationContext {
                authority: ContinuationAuthority::Denied,
                ..context
            },
            ContinuationRejection::AuthorityDenied,
        );
        check(
            ContinuationContext {
                account: AccountStatus::Locked,
                ..context
            },
            ContinuationRejection::AccountUnavailable(AccountStatus::Locked),
        );
        check(
            ContinuationContext {
                handle: HandleVerification::Unverified,
                ..context
            },
            ContinuationRejection::UnverifiedHandle,
        );

        capabilities.permission_modes.clear();
        assert_eq!(
            plan_continuation(&binding, &request, &capabilities, context),
            ContinuationPlan::Reject(ContinuationRejection::PermissionModeUnavailable)
        );
        request.configuration.permission_mode = None;
        capabilities.continuation.clear();
        assert_eq!(
            plan_continuation(&binding, &request, &capabilities, context),
            ContinuationPlan::Reject(ContinuationRejection::ResumeUnavailable)
        );
        request.account_instance = "other".into();
        assert_eq!(
            plan_continuation(
                &binding,
                &request,
                &capabilities,
                ContinuationContext {
                    handoff: HandoffAvailability::Missing,
                    ..context
                }
            ),
            ContinuationPlan::Reject(ContinuationRejection::HandoffMissing)
        );
    }
}
