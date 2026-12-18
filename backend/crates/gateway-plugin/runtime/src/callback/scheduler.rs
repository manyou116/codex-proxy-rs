//! 仅允许全局调度器为当前实例发布整号暂停快照

use super::{PluginCallbacks, denied, invalid};
use crate::RpcReply;
use gateway_admin::model::{AdminError, plugins::instances::PluginInstance};
use gateway_core::{
    account::ProviderAccountId,
    routing::extensions::{SchedulerPause, SchedulerPauses},
};
use gateway_plugin_sdk::{Manifest, PluginFault, Stage, call::policy};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
};

pub(super) struct PausePublisher {
    plugin_id: String,
    snapshot: Mutex<SchedulerPauses>,
}

impl PluginCallbacks {
    pub(crate) fn scheduler_pauses(&self) -> Option<SchedulerPauses> {
        let publisher = self.scheduler.as_ref()?;
        Some(
            publisher
                .snapshot
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .clone(),
        )
    }
}

impl PausePublisher {
    pub(super) fn for_instance(
        instance: &PluginInstance,
        manifest: &Manifest,
    ) -> Result<Option<Arc<Self>>, AdminError> {
        let global = instance.bindings.iter().any(|binding| {
            binding.stage == "scheduling"
                && binding.client_key_ids.is_empty()
                && binding.account_group_ids.is_empty()
                && binding.models.is_empty()
                && binding.provider_ids.is_empty()
        });
        if !global {
            return Ok(None);
        }
        Ok(Some(Arc::new(Self {
            plugin_id: manifest
                .plugin_id()
                .map_err(|_| AdminError::invalid("插件身份无效"))?,
            snapshot: Mutex::default(),
        })))
    }

    pub(super) fn publish(
        &self,
        stage: Stage,
        params: serde_json::Value,
        payload: &[u8],
    ) -> Result<RpcReply, PluginFault> {
        if !matches!(
            stage,
            Stage::Scheduling | Stage::Maintenance | Stage::Management
        ) {
            return Err(denied());
        }
        if params != serde_json::json!({}) {
            return Err(invalid());
        }
        let entries: Vec<policy::SchedulerPause> =
            serde_json::from_slice(payload).map_err(|_| invalid())?;
        let mut next = HashMap::with_capacity(entries.len());
        let now = chrono::Utc::now().timestamp_millis();
        for entry in entries {
            let id = ProviderAccountId::new(entry.account_id).map_err(|_| invalid())?;
            if entry.reason.trim().is_empty()
                || entry.reason.len() > 512
                || entry.reason.chars().any(char::is_control)
                || entry.started_at_ms < 0
                || entry.started_at_ms > now
                || entry.until_ms <= entry.started_at_ms
                || entry.until_ms > 253_402_300_799_999
            {
                return Err(invalid());
            }
            if entry.until_ms <= now {
                continue;
            }
            let pause = SchedulerPause {
                plugin_id: self.plugin_id.clone(),
                reason: entry.reason,
                started_at_ms: entry.started_at_ms,
                until_ms: entry.until_ms,
            };
            if next.insert(id.as_str().to_owned(), pause).is_some() {
                return Err(invalid());
            }
        }
        // 整批校验成功后再替换，失败保留上一次有效快照
        *self
            .snapshot
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = SchedulerPauses(Arc::new(next));
        Ok(RpcReply {
            result: serde_json::json!({}),
            payload: b"null".to_vec(),
        })
    }
}
