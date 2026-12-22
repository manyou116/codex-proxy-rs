//! 可发布能力集合的中立身份、静态目录与保活合同；不解释包格式、进程或管理配置

use std::{
    collections::{BTreeSet, HashMap},
    fmt,
    sync::Arc,
};

use futures::future::BoxFuture;

use crate::routing::{ConfigRevision, ContributedModel, ContributedModelAlias};

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ExtensionSetId(Arc<str>);

impl ExtensionSetId {
    pub fn new(value: String) -> Result<Self, ExtensionPreparationError> {
        if value.is_empty()
            || value.len() > 128
            || !value
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || b"-_".contains(&byte))
        {
            return Err(ExtensionPreparationError);
        }
        Ok(Self(value.into()))
    }

    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// 调度插件声明的整号暂停，仅供管理面展示，不修改原生资格或已有租约
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SchedulerPause {
    pub plugin_id: String,
    pub reason: String,
    pub started_at_ms: i64,
    pub until_ms: i64,
}

/// 一次目录查询持有同一份只读快照，按查询时刻判定到期
#[derive(Clone, Default)]
pub struct SchedulerPauses {
    global: Option<Arc<HashMap<String, SchedulerPause>>>,
    providers: HashMap<String, Arc<HashMap<String, SchedulerPause>>>,
}

impl SchedulerPauses {
    /// 调度绑定在发布时已保证互斥，平台范围来自宿主而非插件上报的内容
    pub fn add_scope(
        &mut self,
        providers: &[String],
        pauses: Arc<HashMap<String, SchedulerPause>>,
    ) {
        if providers.is_empty() {
            self.global = Some(pauses);
        } else {
            for provider in providers {
                self.providers.insert(provider.clone(), pauses.clone());
            }
        }
    }

    #[must_use]
    pub fn active(&self, provider: &str, account_id: &str, now_ms: i64) -> Option<&SchedulerPause> {
        self.providers
            .get(provider)
            .or(self.global.as_ref())?
            .get(account_id)
            .filter(|pause| (pause.started_at_ms..pause.until_ms).contains(&now_ms))
    }
}

/// 发布视图及在途请求持有引用；准备器只能用非拥有索引查找代次
pub trait ExtensionSetLease: Send + Sync {
    fn is_ready(&self) -> bool;

    fn scheduler_pauses(&self) -> SchedulerPauses {
        SchedulerPauses::default()
    }

    /// 与集合一起冻结的目录事实，读取不调用插件进程
    fn model_aliases(&self) -> &[ContributedModelAlias] {
        &[]
    }

    fn models(&self) -> &[ContributedModel] {
        &[]
    }

    /// 本次仍启用但准备失败的实例，用于隔离上次发布的目录名称
    fn failed_owners(&self) -> BTreeSet<&str> {
        BTreeSet::new()
    }

    /// 局部故障已有请求级处理计划时，集合仍可提供服务
    fn can_serve(&self) -> bool {
        self.is_ready()
    }
}

#[derive(Clone)]
pub struct ExtensionSetReference {
    id: ExtensionSetId,
    lease: Arc<dyn ExtensionSetLease>,
    alias_positions: Arc<HashMap<String, usize>>,
}

impl ExtensionSetReference {
    #[must_use]
    pub fn new(id: ExtensionSetId, lease: Arc<dyn ExtensionSetLease>) -> Self {
        // 同名别名以发布顺序中的首条为准，目录投影和请求查找共享这一结果
        let mut alias_positions = HashMap::new();
        for (position, alias) in lease.model_aliases().iter().enumerate() {
            alias_positions
                .entry(alias.id.as_str().to_owned())
                .or_insert(position);
        }
        Self {
            id,
            lease,
            alias_positions: Arc::new(alias_positions),
        }
    }
    #[must_use]
    pub const fn id(&self) -> &ExtensionSetId {
        &self.id
    }
    #[must_use]
    pub fn scheduler_pauses(&self) -> SchedulerPauses {
        self.lease.scheduler_pauses()
    }

    #[must_use]
    pub fn is_ready(&self) -> bool {
        self.lease.is_ready()
    }
    #[must_use]
    pub fn can_serve(&self) -> bool {
        self.lease.can_serve()
    }

    #[must_use]
    pub fn model_aliases(&self) -> &[ContributedModelAlias] {
        self.lease.model_aliases()
    }

    pub(super) fn failed_owners(&self) -> BTreeSet<&str> {
        self.lease.failed_owners()
    }

    pub(super) fn model_alias(&self, id: &str) -> Option<&ContributedModelAlias> {
        self.alias_positions
            .get(id)
            .map(|&position| &self.model_aliases()[position])
    }

    pub(super) fn effective_model_aliases(&self) -> impl Iterator<Item = &ContributedModelAlias> {
        let aliases = self.model_aliases();
        self.alias_positions
            .values()
            .map(|&position| &aliases[position])
    }

    #[must_use]
    pub fn models(&self) -> &[ContributedModel] {
        self.lease.models()
    }
}

impl fmt::Debug for ExtensionSetReference {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ExtensionSetReference")
            .field("id", &self.id)
            .finish_non_exhaustive()
    }
}

#[derive(Debug, Clone, Copy, thiserror::Error)]
#[error("extension preparation is unavailable")]
pub struct ExtensionPreparationError;

/// 准备阶段读取与请求快照相同的持久 revision；不得自行发布当前代次
pub trait ExtensionPreparationPort: Send + Sync {
    /// 初始发布尚无可读快照，注册阶段沿用本次编译的正文预算
    fn prepare_with_request_body_limit(
        &self,
        revision: ConfigRevision,
        _request_body_limit: usize,
    ) -> BoxFuture<'_, Result<ExtensionSetReference, ExtensionPreparationError>> {
        self.prepare(revision)
    }

    fn prepare(
        &self,
        revision: ConfigRevision,
    ) -> BoxFuture<'_, Result<ExtensionSetReference, ExtensionPreparationError>>;
}
