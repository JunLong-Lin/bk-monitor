"""
索引组聚类的有效成员口径、路由同步与生命周期清理入口。
"""

import copy
import uuid
from contextlib import contextmanager

from django.core.cache import cache
from django.db import transaction
from django.utils.functional import cached_property

from apps.api import TransferApi
from apps.log_clustering.constants import (
    QUIX_SIGNATURE_FIELD,
    SIGNATURE_FIELD,
    ClusteringRuntimePhaseEnum,
)
from apps.log_clustering.exceptions import (
    ClusteringGroupLockException,
    ClusteringIndexSetNotExistException,
)
from apps.log_clustering.handlers.quix.adapter import clustering_table_id
from apps.log_clustering.models import (
    ClusteringConfig,
    ClusteringGroupConfig,
    LogClusteringRuntime,
)
from apps.log_search.handlers.index_set import BaseIndexSetHandler, IndexSetHandler
from apps.log_search.models import LogIndexSet, Scenario, Space
from apps.utils.log import logger
from bkm_space.utils import space_uid_to_bk_biz_id

GROUP_CLUSTERING_LOCK_PREFIX = "bklog:group_clustering"
GROUP_CLUSTERING_LOCK_TTL = 60


@contextmanager
def group_clustering_lock(group_id: int, ttl: int = GROUP_CLUSTERING_LOCK_TTL):
    key = f"{GROUP_CLUSTERING_LOCK_PREFIX}:{group_id}"
    token = uuid.uuid4().hex
    if not cache.add(key, token, timeout=ttl):
        raise ClusteringGroupLockException(ClusteringGroupLockException.MESSAGE.format(group_id=group_id))
    try:
        yield
    finally:
        try:
            if cache.get(key) == token:
                cache.delete(key)
        except Exception:
            logger.exception("release group clustering lock failed, group_id=%s", group_id)


def get_group_config(group: LogIndexSet) -> ClusteringGroupConfig | None:
    return ClusteringGroupConfig.objects.filter(index_set_id=group.index_set_id).first()


def ensure_group_config(group: LogIndexSet) -> ClusteringGroupConfig:
    config = get_group_config(group)
    if config:
        return config
    existing = ClusteringGroupConfig.origin_objects.filter(index_set_id=group.index_set_id).first()
    if existing:
        existing.is_deleted = False
        existing.deleted_at = None
        existing.deleted_by = None
        existing.save(update_fields=["is_deleted", "deleted_at", "deleted_by", "updated_at", "updated_by"])
        return existing
    bk_biz_id = space_uid_to_bk_biz_id(group.space_uid) or 0
    config, __ = ClusteringGroupConfig.objects.get_or_create(
        index_set_id=group.index_set_id,
        defaults={
            "bk_biz_id": bk_biz_id,
            "related_space_pre_bk_biz_id": bk_biz_id or None,
            "group_fields": [],
        },
    )
    return config


class GroupClusteringContext:
    """索引组聚类的统一有效成员范围与路由期望集合。"""

    def __init__(self, group: LogIndexSet, tenant_id: str | None = None):
        self.group = group
        self.group_id = int(group.index_set_id)
        self.bk_tenant_id = tenant_id or Space.get_tenant_id(space_uid=group.space_uid)

    @property
    def clustered_data_label(self) -> str:
        return f"bklog_index_set_{self.group_id}_clustered"

    @property
    def pattern_data_label(self) -> str:
        return f"bklog_index_set_{self.group_id}_pattern"

    @property
    def router_space(self) -> tuple[str, str]:
        space_uid = self.group.space_uid or ""
        if "__" not in space_uid:
            return "", ""
        space_type, space_id = space_uid.split("__", 1)
        return space_type, space_id

    @property
    def bk_biz_id(self) -> int:
        config = get_group_config(self.group)
        if config:
            return config.related_space_pre_bk_biz_id or config.bk_biz_id
        return space_uid_to_bk_biz_id(self.group.space_uid) or 0

    @cached_property
    def member_child_ids(self) -> list[int]:
        return list(dict.fromkeys(self.group.get_child_index_set_ids()))

    @cached_property
    def active_child_index_sets(self) -> dict[int, LogIndexSet]:
        return {
            child.index_set_id: child
            for child in LogIndexSet.objects.filter(index_set_id__in=self.member_child_ids, is_active=True).order_by(
                "index_set_id"
            )
        }

    @property
    def active_child_ids(self) -> list[int]:
        return sorted(self.active_child_index_sets)

    @property
    def N(self) -> int:
        return len(self.active_child_ids)

    @cached_property
    def all_runtimes(self) -> dict[int, LogClusteringRuntime]:
        return {
            runtime.index_set_id: runtime
            for runtime in LogClusteringRuntime.objects.filter(
                bk_tenant_id=self.bk_tenant_id, index_set_id__in=self.active_child_ids
            ).order_by("index_set_id")
        }

    @cached_property
    def effective_runtimes(self) -> dict[int, LogClusteringRuntime]:
        phases = (ClusteringRuntimePhaseEnum.RUNNING.value, ClusteringRuntimePhaseEnum.UPDATING.value)
        return {
            child_id: runtime
            for child_id, runtime in sorted(self.all_runtimes.items())
            if runtime.phase in phases and runtime.active_config
        }

    @property
    def M(self) -> int:
        return len(self.effective_runtimes)

    @cached_property
    def quix_child_ids(self) -> list[int]:
        return sorted(self.effective_runtimes)

    @cached_property
    def legacy_bkdata_child_ids(self) -> list[int]:
        remaining = [child_id for child_id in self.active_child_ids if child_id not in self.all_runtimes]
        if not remaining:
            return []
        configs = (
            ClusteringConfig.objects.filter(
                index_set_id__in=remaining,
                signature_enable=True,
                access_finished=True,
            )
            .exclude(clustered_rt__isnull=True)
            .exclude(clustered_rt="")
            .values_list("index_set_id", flat=True)
        )
        return sorted({int(child_id) for child_id in configs})

    @cached_property
    def not_connected_child_ids(self) -> list[int]:
        connected = set(self.effective_runtimes) | set(self.legacy_bkdata_child_ids)
        return [child_id for child_id in self.active_child_ids if child_id not in connected]

    @cached_property
    def child_log_paths(self) -> dict[int, str]:
        return {
            child_id: str((runtime.active_config or {}).get("input_mapping", {}).get("log") or "")
            for child_id, runtime in self.effective_runtimes.items()
        }

    @cached_property
    def virtual_table_to_child(self) -> dict[str, int]:
        mapping = {}
        for child_id in sorted(self.effective_runtimes):
            mapping[self.clustered_table_id(child_id)] = child_id
            mapping[self.pattern_table_id(child_id)] = child_id
        return mapping

    def clustered_table_id(self, child_id: int) -> str:
        return f"bklog_index_set_{self.group_id}_c_{child_id}_clustered.__default__"

    def pattern_table_id(self, child_id: int) -> str:
        return f"bklog_index_set_{self.group_id}_c_{child_id}_pattern.__default__"

    def clustered_origin(self, child_id: int) -> str:
        runtime = self.effective_runtimes[child_id]
        result_mode = (runtime.active_config or {}).get("result_mode", "update_original")
        if result_mode == "append":
            return clustering_table_id(runtime, "clustered")
        return runtime.table_id

    def pattern_origin(self, child_id: int) -> str:
        return clustering_table_id(self.effective_runtimes[child_id], "pattern")

    @cached_property
    def group_alias_mappings(self):
        if not self.group.query_alias_settings:
            return None
        try:
            mappings, __ = IndexSetHandler.get_rt_alias_settings(self.group_id, self.group.query_alias_settings)
        except Exception:
            logger.warning("resolve group alias settings failed, group_id=%s", self.group_id, exc_info=True)
            return False
        return mappings

    @cached_property
    def _nanos_table_ids(self) -> set[str]:
        from apps.log_databus.models import CollectorConfig

        table_ids = [runtime.table_id for runtime in self.effective_runtimes.values() if runtime.table_id]
        if not table_ids:
            return set()
        return set(
            CollectorConfig.objects.filter(table_id__in=table_ids, is_nanos=True).values_list("table_id", flat=True)
        )

    def _build_clustered_aliases(self, child_id: int) -> list[dict]:
        runtime = self.effective_runtimes[child_id]
        mapping = self.group_alias_mappings
        if mapping is False:
            # 字段解析失败时保留全量别名，避免一次抖动把已有别名清空
            aliases = copy.deepcopy(self.group.query_alias_settings or [])
            include_nanos = False
        elif mapping is None:
            aliases = []
            include_nanos = True
        else:
            resolved = runtime.table_id in mapping
            aliases = copy.deepcopy(mapping.get(runtime.table_id) or []) if resolved else []
            include_nanos = resolved
        ordered = [{"field_name": QUIX_SIGNATURE_FIELD, "query_alias": SIGNATURE_FIELD}]
        ordered.extend(alias for alias in aliases if alias.get("query_alias") != SIGNATURE_FIELD)
        if include_nanos and runtime.table_id in self._nanos_table_ids:
            ordered.append({"field_name": "dtEventTimeStampNanos", "query_alias": "dtEventTimeStamp"})
        result = []
        seen = set()
        for alias in ordered:
            query_alias = alias.get("query_alias")
            if not query_alias or query_alias in seen:
                continue
            seen.add(query_alias)
            result.append(alias)
        return result

    def build_table_info(self, child_id: int, kind: str) -> dict:
        origin_table_id = self.clustered_origin(child_id) if kind == "clustered" else self.pattern_origin(child_id)
        table_id = self.clustered_table_id(child_id) if kind == "clustered" else self.pattern_table_id(child_id)
        info = {
            "table_id": table_id,
            "origin_table_id": origin_table_id,
            "storage_type": "elasticsearch",
            "source_type": Scenario.LOG,
            "follow_origin_storage": True,
            "index_set": origin_table_id.replace(".", "_"),
            "is_enable": True,
            "options": [{"name": "need_add_time", "value_type": "bool", "value": "true"}],
        }
        if kind == "clustered":
            info["query_alias_settings"] = self._build_clustered_aliases(child_id)
        return info

    @cached_property
    def expected_routes(self) -> dict[str, list[dict]]:
        child_ids = sorted(self.effective_runtimes)
        return {
            self.clustered_data_label: [self.build_table_info(child_id, "clustered") for child_id in child_ids],
            self.pattern_data_label: [self.build_table_info(child_id, "pattern") for child_id in child_ids],
        }

    def summary(self) -> dict:
        return {
            "total_child_count": self.N,
            "clustered_child_count": self.M,
            "unsupported_bkdata_count": len(self.legacy_bkdata_child_ids),
            "effective_child_ids": sorted(self.effective_runtimes),
            "unsupported_bkdata_child_ids": self.legacy_bkdata_child_ids,
            "not_connected_child_ids": self.not_connected_child_ids,
        }


class GroupClusteringConfigHandler:
    """索引组聚类配置摘要与接入状态查询。"""

    def __init__(self, index_set_id: int):
        self.index_set_id = int(index_set_id)
        self.group = LogIndexSet.objects.filter(index_set_id=self.index_set_id, is_group=True).first()
        if not self.group:
            raise ClusteringIndexSetNotExistException(
                ClusteringIndexSetNotExistException.MESSAGE.format(index_set_id=self.index_set_id)
            )

    def _summary_payload(self) -> dict:
        context = GroupClusteringContext(self.group)
        config = get_group_config(self.group)
        return {
            "is_group": True,
            "index_set_id": self.index_set_id,
            "index_set_name": self.group.index_set_name,
            "access_finished": context.M > 0,
            "is_active": context.M > 0,
            "group_fields": list(config.group_fields or []) if config else [],
            "new_cls_strategy_enable": bool(config.new_cls_strategy_enable) if config else False,
            "normal_strategy_enable": bool(config.normal_strategy_enable) if config else False,
            "placeholder_analysis_supported": False,
            "group_summary": context.summary(),
        }

    def retrieve(self) -> dict:
        return self._summary_payload()

    def get_access_status(self, **kwargs) -> dict:
        payload = self._summary_payload()
        payload["status"] = "finished" if payload["access_finished"] else "not_joined"
        return payload

    def update_group_fields(self, group_fields: list[str]) -> dict:
        dedup_fields = list(dict.fromkeys(field for field in group_fields or [] if field))
        config = ensure_group_config(self.group)
        config.group_fields = dedup_fields
        config.save(update_fields=["group_fields", "updated_at", "updated_by"])
        if config.new_cls_strategy_enable:
            from apps.log_clustering.handlers.clustering_monitor import ClusteringMonitorHandler

            ClusteringMonitorHandler(self.index_set_id).resave_new_cls_clustering_strategy()
        return self._summary_payload()


def _group_clean_data_labels(group_id: int) -> list[str]:
    base = f"bklog_index_set_{group_id}"
    return [base, f"{base}_analysis", f"{base}_clustered", f"{base}_pattern"]


def clean_group_clustering_router(group_id: int, space_uid: str, data_labels: list[str]) -> None:
    if "__" not in (space_uid or ""):
        raise RuntimeError(f"invalid group space_uid: {space_uid}")
    space_type, space_id = space_uid.split("__", 1)
    for data_label in data_labels:
        result = TransferApi.clean_log_router(
            {"data_label": data_label, "space_type": space_type, "space_id": space_id}
        )
        if isinstance(result, dict) and (result.get("result") is False or result.get("error") or result.get("errors")):
            raise RuntimeError(f"clean group clustering route failed: {data_label}, result={result}")


def _cleanup_group_alerts(group_id: int, bk_biz_id: int | None) -> None:
    from apps.log_clustering.handlers.quix.cleanup import ClusteringAlertCleaner

    ClusteringAlertCleaner(group_id, is_group=True, bk_biz_id=bk_biz_id).run()


def sync_group_routes(context: GroupClusteringContext) -> None:
    space_type, space_id = context.router_space
    if not (space_type and space_id):
        raise RuntimeError(f"invalid group space_uid: {context.group.space_uid}")
    for data_label, table_infos in context.expected_routes.items():
        if not table_infos:
            continue
        TransferApi.bulk_create_or_update_log_router(
            {
                "space_type": space_type,
                "space_id": space_id,
                "data_label": data_label,
                "table_info": table_infos,
            }
        )


def perform_group_clustering_sync(
    group_id: int,
    tenant_id: str | None = None,
    space_uid: str | None = None,
    bk_biz_id: int | None = None,
    clean_all: bool = False,
) -> None:
    """按索引组当前有效成员同步聚类路由；M=0 或已删除组先收口告警再清路由。"""
    with group_clustering_lock(group_id):
        group = LogIndexSet.objects.filter(index_set_id=group_id, is_group=True).first()
        if not group:
            if not space_uid:
                return
            _cleanup_group_alerts(group_id, bk_biz_id)
            labels = (
                _group_clean_data_labels(group_id)
                if clean_all
                else [
                    f"bklog_index_set_{group_id}_clustered",
                    f"bklog_index_set_{group_id}_pattern",
                ]
            )
            clean_group_clustering_router(group_id, space_uid, labels)
            ClusteringGroupConfig.objects.filter(index_set_id=group_id).delete()
            return

        context = GroupClusteringContext(group, tenant_id=tenant_id)
        if context.M == 0:
            _cleanup_group_alerts(group_id, context.bk_biz_id)
            clean_group_clustering_router(
                group_id, group.space_uid, [context.clustered_data_label, context.pattern_data_label]
            )
            return
        sync_group_routes(context)


def _dispatch_group_sync(states: list[tuple[int, str | None]]) -> None:
    from apps.log_clustering.tasks.group import sync_group_clustering_routes

    for group_id, tenant_id in states:
        try:
            sync_group_clustering_routes.delay(group_id, tenant_id)
        except Exception:
            logger.exception("dispatch group clustering route sync failed, group_id=%s", group_id)


def schedule_group_clustering_route_sync(group_ids: list[int], tenant_id: str | None = None) -> None:
    unique_ids = list(dict.fromkeys(int(group_id) for group_id in group_ids if group_id))
    if not unique_ids:
        return
    states = [(group_id, tenant_id) for group_id in unique_ids]
    transaction.on_commit(lambda: _dispatch_group_sync(states))


def schedule_parent_group_clustering_sync(
    index_set_id: int,
    *,
    sync_normal_route: bool = False,
    tenant_id: str | None = None,
) -> None:
    child = LogIndexSet.objects.filter(index_set_id=index_set_id).first()
    if not child:
        return
    parent_ids = child.get_parent_index_set_ids()
    if not parent_ids:
        return
    schedule_group_clustering_route_sync(parent_ids, tenant_id=tenant_id)
    if sync_normal_route:
        BaseIndexSetHandler.schedule_sync_router_by_ids(parent_ids)


def _dispatch_group_delete_cleanup(group_id: int, tenant_id: str | None, space_uid: str, bk_biz_id: int | None) -> None:
    from apps.log_clustering.tasks.group import sync_group_clustering_routes

    try:
        sync_group_clustering_routes.delay(group_id, tenant_id, space_uid, bk_biz_id, True)
    except Exception:
        logger.exception("dispatch group clustering delete cleanup failed, group_id=%s", group_id)


def schedule_group_clustering_delete_cleanup(
    group_id: int,
    tenant_id: str | None,
    space_uid: str,
    bk_biz_id: int | None,
) -> None:
    transaction.on_commit(lambda: _dispatch_group_delete_cleanup(group_id, tenant_id, space_uid, bk_biz_id))
