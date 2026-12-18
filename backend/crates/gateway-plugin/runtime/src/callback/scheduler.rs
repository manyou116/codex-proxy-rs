//! 实例级整号暂停展示扩展，使用官方 SDK 的通用回调，不改变调度决定

use super::{PluginCallbacks, denied, invalid};
use crate::RpcReply;
use gateway_admin::model::{AdminError, plugins::instances::PluginInstance};
use gateway_core::{
    account::ProviderAccountId,
    routing::extensions::{SchedulerPause, SchedulerPauses},
};
use gateway_plugin_sdk::{Manifest, PluginFault, Stage};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
};

pub(super) const PUBLISH_PAUSES: &str = "host.scheduler.publish_pauses";

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct PauseEntry {
    account_id: String,
    reason: String,
    started_at_ms: i64,
    until_ms: i64,
}

pub(super) struct PausePublisher {
    plugin_id: String,
    providers: Vec<String>,
    snapshot: Mutex<Arc<HashMap<String, SchedulerPause>>>,
}

impl PluginCallbacks {
    pub(crate) fn collect_scheduler_pauses(&self, output: &mut SchedulerPauses) {
        if let Some(publisher) = &self.scheduler {
            let snapshot = publisher
                .snapshot
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .clone();
            if !snapshot.is_empty() {
                output.add_scope(&publisher.providers, snapshot);
            }
        }
    }
}

impl PausePublisher {
    pub(super) fn for_instance(
        instance: &PluginInstance,
        manifest: &Manifest,
    ) -> Result<Option<Arc<Self>>, AdminError> {
        let Some(binding) = instance.bindings.iter().find(|binding| {
            binding.stage == "scheduling"
                && binding.client_key_ids.is_empty()
                && binding.account_group_ids.is_empty()
                && binding.models.is_empty()
        }) else {
            return Ok(None);
        };
        Ok(Some(Arc::new(Self {
            plugin_id: manifest
                .plugin_id()
                .map_err(|_| AdminError::invalid("插件身份无效"))?,
            providers: binding.provider_ids.clone(),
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
        let entries: Vec<PauseEntry> = serde_json::from_slice(payload).map_err(|_| invalid())?;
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
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Arc::new(next);
        Ok(RpcReply {
            result: serde_json::json!({}),
            payload: b"null".to_vec(),
        })
    }
}
