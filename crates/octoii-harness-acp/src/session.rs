use std::path::PathBuf;

use agent_client_protocol::Agent;
use agent_client_protocol::v2::{ConnectionTo, schema as acp};
use octoii_harness_core::{ContinuationOperation, HarnessCapabilities, HarnessError, OpenSession};

use crate::request_error;

#[derive(Clone)]
pub(crate) struct Session {
    pub(crate) id: acp::SessionId,
    pub(crate) cwd: PathBuf,
    selectors: Vec<acp::SessionConfigOption>,
}

impl Session {
    pub(crate) fn new(
        id: acp::SessionId,
        cwd: PathBuf,
        selectors: Vec<acp::SessionConfigOption>,
    ) -> Result<Self, HarnessError> {
        if id.0.trim().is_empty() {
            return Err(HarnessError::Protocol(
                "ACP returned an empty session id".into(),
            ));
        }
        Ok(Self { id, cwd, selectors })
    }

    pub(crate) fn update_config(&mut self, update: &acp::SessionUpdate) {
        if let acp::SessionUpdate::ConfigOptionUpdate(update) = update {
            self.selectors.clone_from(&update.config_options);
        }
    }

    pub(crate) fn capabilities(&self, upper: &HarnessCapabilities) -> HarnessCapabilities {
        let mut capabilities = upper.clone();
        let model = self.selector(acp::SessionConfigOptionCategory::Model);
        if model.is_none() {
            capabilities
                .continuation
                .remove(&ContinuationOperation::SwitchModel);
        }
        let mode = self.selector(acp::SessionConfigOptionCategory::Mode);
        capabilities
            .permission_modes
            .retain(|value| mode.is_some_and(|(_, select)| selectable(select, value)));
        if capabilities.permission_modes.is_empty() {
            capabilities
                .continuation
                .remove(&ContinuationOperation::SwitchPermissionMode);
        }
        capabilities
    }

    pub(crate) async fn configure(
        &mut self,
        connection: &ConnectionTo<Agent>,
        upper: &HarnessCapabilities,
        request: &OpenSession,
    ) -> Result<(), HarnessError> {
        let capabilities = self.capabilities(upper);
        let (model, mode) = (request.model.as_deref(), request.permission_mode.as_deref());
        if let Some(model) = model
            && (!capabilities
                .continuation
                .contains(&ContinuationOperation::SwitchModel)
                || !self
                    .selector(acp::SessionConfigOptionCategory::Model)
                    .is_some_and(|(_, select)| selectable(select, model)))
        {
            return Err(HarnessError::Unsupported(
                "ACP session did not advertise the requested model".into(),
            ));
        }
        if let Some(mode) = mode
            && (!capabilities
                .continuation
                .contains(&ContinuationOperation::SwitchPermissionMode)
                || !capabilities.permission_modes.contains(mode))
        {
            return Err(HarnessError::Unsupported(
                "ACP session did not advertise the requested permission mode".into(),
            ));
        }

        if let Some(mode) = mode {
            self.set_selector(connection, acp::SessionConfigOptionCategory::Mode, mode)
                .await?;
        }
        if let Some(model) = model {
            self.set_selector(connection, acp::SessionConfigOptionCategory::Model, model)
                .await?;
        }
        Ok(())
    }

    fn selector(
        &self,
        category: acp::SessionConfigOptionCategory,
    ) -> Option<(&acp::SessionConfigOption, &acp::SessionConfigSelect)> {
        self.selectors.iter().find_map(|option| {
            if option.category.as_ref() == Some(&category)
                && let acp::SessionConfigKind::Select(select) = &option.kind
            {
                return Some((option, select));
            }
            None
        })
    }

    async fn set_selector(
        &mut self,
        connection: &ConnectionTo<Agent>,
        category: acp::SessionConfigOptionCategory,
        value: &str,
    ) -> Result<(), HarnessError> {
        let Some((option, select)) = self.selector(category.clone()) else {
            return Err(HarnessError::Unsupported(
                "ACP session removed the requested selector".into(),
            ));
        };
        if !selectable(select, value) {
            return Err(HarnessError::Unsupported(
                "ACP session removed the requested selector value".into(),
            ));
        }
        if &*select.current_value.0 == value {
            return Ok(());
        }

        let response = connection
            .send_request(acp::SetSessionConfigOptionRequest::new(
                self.id.clone(),
                option.config_id.clone(),
                acp::SessionConfigValueId::new(value),
            ))
            .block_task()
            .await
            .map_err(request_error)?;
        self.selectors = response.config_options;
        if self
            .selector(category)
            .is_some_and(|(_, select)| &*select.current_value.0 == value)
        {
            Ok(())
        } else {
            Err(HarnessError::Protocol(
                "ACP agent did not confirm the requested session configuration".into(),
            ))
        }
    }
}

fn selectable(select: &acp::SessionConfigSelect, value: &str) -> bool {
    match &select.options {
        acp::SessionConfigSelectOptions::Ungrouped(options) => {
            options.iter().any(|option| &*option.value.0 == value)
        }
        acp::SessionConfigSelectOptions::Grouped(groups) => groups
            .iter()
            .flat_map(|group| &group.options)
            .any(|option| &*option.value.0 == value),
        _ => false,
    }
}
