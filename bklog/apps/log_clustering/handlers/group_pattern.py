"""
索引组聚类查询适配、备注/负责人共享与策略绑定读取。
"""

import copy
from collections import defaultdict

from django.conf import settings
from django.db import transaction

from apps.api import MonitorApi
from apps.exceptions import ValidationError
from apps.log_clustering.constants import (
    AGGS_FIELD_PREFIX,
    DEFAULT_ACTION_NOTICE,
    DEFAULT_ALERT_NOTICE,
    HOUR_MINUTES,
    MIN_COUNT,
    NEW_CLASS_QUERY_TIME_RANGE,
    QUIX_SIGNATURE_FIELD,
    SIGNATURE_FIELD,
)
from apps.log_clustering.exceptions import ClusteringIndexSetNotExistException
from apps.log_clustering.handlers.group import (
    GroupClusteringConfigHandler,
    GroupClusteringContext,
    get_group_config,
)
from apps.log_clustering.handlers.pattern import PatternHandler
from apps.log_clustering.handlers.quix.query import ClusteredLogQuery, QuixPatternHandler
from apps.log_clustering.models import ClusteringGroupPatternStrategy, ClusteringRemark
from apps.log_search.models import LogIndexSet
from apps.log_unifyquery.partial import is_partial_result
from apps.models import model_to_dict
from apps.utils.db import array_hash
from apps.utils.local import get_local_param
from apps.utils.time_handler import generate_time_range, generate_time_range_shift
from bkm_space.utils import space_uid_to_bk_biz_id


class _GroupConfigAdapter:
    """把组配置适配成现有 PatternHandler 读取的字段集合。"""

    def __init__(self, group: LogIndexSet, config):
        self.bk_biz_id = config.bk_biz_id if config else (space_uid_to_bk_biz_id(group.space_uid) or 0)
        self.related_space_pre_bk_biz_id = config.related_space_pre_bk_biz_id if config else None
        self.group_fields = list(config.group_fields or []) if config else []
        self.new_cls_strategy_output = ""
        self.new_cls_pattern_rt = ""
        self.signature_pattern_rt = ""
        self.model_output_rt = ""
        self.model_id = ""
        self.clustering_fields = ""
        self.log_count_aggregation_flow = {}
        self.new_cls_index_set_id = None
        self.new_cls_strategy_enable = bool(config.new_cls_strategy_enable) if config else False
        self.normal_strategy_enable = bool(config.normal_strategy_enable) if config else False


class _GroupRuntimeAdapter:
    """GroupPatternHandler 只需要运行态索引集与租户标识。"""

    def __init__(self, context: GroupClusteringContext):
        self.index_set_id = context.group_id
        self.bk_tenant_id = context.bk_tenant_id
        self.active_config = {}


class GroupClusteredLogQuery(ClusteredLogQuery):
    def __init__(self, params):
        super().__init__(params, allow_partial_results=True)
        self.is_partial = False

    def query_pattern(self):
        query_condition = copy.deepcopy(self.base_dict)
        dimensions = [self.agg_field] + self.search_params.get("group_by", [])
        limit = self.search_params.get("size", 10000)
        for query in query_condition["query_list"]:
            query["limit"] = limit
            query["function"] = [{"method": "count", "dimensions": dimensions}]
        query_condition.update({"order_by": ["-_value"]})
        result = self.query_ts_reference(query_condition, raise_exception=False) or {}
        self.is_partial = is_partial_result(result)
        result = self.deal_with_result_clustering_dimensions_order(result, dimensions)
        return sorted(self.handle_result_formats(result), key=lambda row: row["doc_count"], reverse=True)


class GroupPatternHandler(QuixPatternHandler):
    """复用 QuixPatternHandler，按索引组配置适配成员、路由与策略绑定。"""

    def __init__(self, index_set_id: int, query: dict):
        self.group = LogIndexSet.objects.filter(index_set_id=int(index_set_id), is_group=True).first()
        if not self.group:
            raise ClusteringIndexSetNotExistException(
                ClusteringIndexSetNotExistException.MESSAGE.format(index_set_id=index_set_id)
            )
        self.context = GroupClusteringContext(self.group)
        self._config_record = get_group_config(self.group)
        self._levels = {
            str((runtime.active_config or {}).get("distance_threshold", "")).replace(".", "")
            for runtime in self.context.effective_runtimes.values()
            if (runtime.active_config or {}).get("distance_threshold")
        }
        self._yoy_compare_partial = False
        super().__init__(_GroupRuntimeAdapter(self.context), query)

    def _get_clustering_config(self):
        return _GroupConfigAdapter(self.group, self._config_record)

    def _get_strategy_binding(self, exact_remark) -> tuple[int, bool]:
        if not exact_remark:
            return 0, False
        binding = ClusteringGroupPatternStrategy.objects.filter(
            index_set_id=self._index_set_id, remark_id=exact_remark["id"]
        ).first()
        if not binding:
            return 0, False
        return int(binding.strategy_id or 0), bool(binding.strategy_enabled)

    def pattern_search(self):
        if not self.context.effective_runtimes or self._pattern_level not in self._levels:
            return []
        self._yoy_compare_partial = False
        rows = PatternHandler.pattern_search(self)
        if self._include_origin_log:
            self._fill_origin_logs(rows)
        if self._year_on_year_hour and self._yoy_compare_partial:
            for row in rows:
                row["year_on_year_count"] = None
                row["year_on_year_percentage"] = None
        return rows

    def _normalize_signature_additions(self, additions: list[dict] | None) -> list[dict]:
        expected_dist = f"{AGGS_FIELD_PREFIX}_{self._pattern_level}"
        normalized = []
        for item in copy.deepcopy(additions or []):
            field = str(item.get("field") or "")
            if field.startswith(AGGS_FIELD_PREFIX + "_"):
                if field != expected_dist:
                    raise ValidationError("签名过滤条件与生效的聚类档位不一致")
                item["field"] = SIGNATURE_FIELD
            elif field in (SIGNATURE_FIELD, QUIX_SIGNATURE_FIELD):
                item["field"] = SIGNATURE_FIELD
            normalized.append(item)
        return normalized

    def _build_group_query(self, query: dict) -> GroupClusteredLogQuery:
        params = copy.deepcopy(query)
        params["addition"] = self._normalize_signature_additions(params.get("addition"))
        params["index_set_ids"] = [self._index_set_id]
        if not params.get("bk_biz_id"):
            params["bk_biz_id"] = self._query.get("bk_biz_id") or self.context.bk_biz_id
        params.setdefault("keyword", "*")
        params.setdefault("time_range", "customized")
        params.setdefault("start_time", self._query.get("start_time"))
        params.setdefault("end_time", self._query.get("end_time"))
        params["agg_field"] = SIGNATURE_FIELD
        return GroupClusteredLogQuery(params)

    def _get_pattern_aggs_result(self, index_set_id, query):
        return self._build_group_query(query).query_pattern()

    def _get_year_on_year_aggs_result(self, query=None) -> dict:
        if self._year_on_year_hour == MIN_COUNT:
            return {}
        new_query = copy.deepcopy(query) if query else copy.deepcopy(self._query)
        start_time, end_time = generate_time_range_shift(
            new_query["start_time"], new_query["end_time"], self._year_on_year_hour * HOUR_MINUTES
        )
        new_query["start_time"] = start_time.strftime("%Y-%m-%d %H:%M:%S")
        new_query["end_time"] = end_time.strftime("%Y-%m-%d %H:%M:%S")
        new_query["time_range"] = "customized"
        handler = self._build_group_query(new_query)
        buckets = handler.query_pattern()
        if handler.is_partial:
            self._yoy_compare_partial = True
        for bucket in buckets:
            bucket["key"] = f"{bucket['key']}|{bucket.get('group', '')}"
        return array_hash(buckets, "key", "doc_count")

    def _get_new_class(self):
        start_time, end_time = generate_time_range(
            NEW_CLASS_QUERY_TIME_RANGE,
            self._query["start_time"],
            self._query["end_time"],
            get_local_param("time_zone", settings.TIME_ZONE),
        )
        return self._get_new_class_from_alerts(start_time, end_time)

    def _pattern_table_label(self) -> str:
        return f"bklog_index_set_{self._index_set_id}_pattern"

    def _pattern_index_set_ids(self) -> list[str]:
        return [str(child_id) for child_id in self.context.quix_child_ids]

    def _pattern_tenant_id(self) -> str:
        return self.context.bk_tenant_id

    def _pattern_lookup_start(self):
        page_start, __ = generate_time_range(
            "customized",
            self._query["start_time"],
            self._query["end_time"],
            get_local_param("time_zone", settings.TIME_ZONE),
        )
        return page_start.shift(days=-1)

    def _fill_origin_logs(self, rows: list[dict]) -> None:
        if not rows:
            return
        child_paths = self.context.child_log_paths
        distinct_paths = {path for path in child_paths.values() if path}
        common_path = next(iter(distinct_paths)) if len(distinct_paths) == 1 else ""
        virtual_to_child = self.context.virtual_table_to_child
        grouped = defaultdict(list)
        for row in rows:
            grouped[tuple(str(value) for value in row["group"])].append(row)
        for group_values, group_rows in grouped.items():
            for batch in self._chunk_values(group_rows, 500):
                params = copy.deepcopy(self._query)
                params["addition"] = self._normalize_signature_additions(params.get("addition"))
                for field, value in zip(self._group_by, group_values):
                    params["addition"].append({"field": field, "operator": "is", "value": value})
                params["addition"].append(
                    {
                        "field": SIGNATURE_FIELD,
                        "operator": "is one of",
                        "value": [row["signature"] for row in batch],
                    }
                )
                params["index_set_ids"] = [self._index_set_id]
                params["agg_field"] = ""
                params["size"] = len(batch)
                if not params.get("bk_biz_id"):
                    params["bk_biz_id"] = self._query.get("bk_biz_id") or self.context.bk_biz_id
                params.setdefault("keyword", "*")
                params.setdefault("time_range", "customized")
                query = GroupClusteredLogQuery(params)
                request = copy.deepcopy(query.base_dict)
                request["limit"] = len(batch)
                request["order_by"] = ["-dtEventTimeStamp"]
                for query_item in request.get("query_list") or []:
                    query_item["collapse"] = {"field": SIGNATURE_FIELD}
                raw = query.query_ts_raw(request, raise_exception=True) or {}
                raw_logs = raw.get("list") or []
                raw_tables = [log.get("__result_table") for log in raw_logs]
                dealt = query._deal_query_result({**copy.deepcopy(raw), "list": raw_logs})
                hits = dealt.get("origin_log_list") or []
                samples = {}
                for index, hit in enumerate(hits):
                    signature = hit.get(SIGNATURE_FIELD) or hit.get(QUIX_SIGNATURE_FIELD)
                    if not signature or signature in samples:
                        continue
                    table_id = raw_tables[index] if index < len(raw_tables) else hit.get("__result_table")
                    samples[signature] = (hit, table_id)
                for row in batch:
                    sample_info = samples.get(row["signature"])
                    if not sample_info:
                        row["origin_log"] = ""
                        continue
                    hit, table_id = sample_info
                    path = ""
                    if table_id and table_id in virtual_to_child:
                        path = child_paths.get(virtual_to_child[table_id], "")
                    elif table_id and f"{table_id}.__default__" in virtual_to_child:
                        path = child_paths.get(virtual_to_child[f"{table_id}.__default__"], "")
                    elif not table_id:
                        path = common_path
                    value = hit
                    resolved = bool(path)
                    if resolved:
                        for key in path.split("."):
                            if isinstance(value, dict) and key in value:
                                value = value[key]
                            else:
                                resolved = False
                                break
                    if not resolved or isinstance(value, dict | list) or value is None:
                        row["origin_log"] = ""
                    else:
                        row["origin_log"] = str(value)

    def update_group_fields(self, group_fields: list[str]) -> dict:
        return GroupClusteringConfigHandler(self._index_set_id).update_group_fields(group_fields)

    def set_clustering_owner(self, params: dict):
        return apply_shared_remark_owner(self, params)


def _update_notice_group_receivers(notice_group_id: int, bk_biz_id: int, owners: list[str]) -> None:
    if not notice_group_id:
        return
    if settings.USE_NEW_MONITOR_APIGATEWAY:
        user_groups = MonitorApi.search_user_groups({"bk_biz_ids": [bk_biz_id], "ids": [notice_group_id]})
        if not user_groups:
            return
        user_group = user_groups[0]
        MonitorApi.save_notice_group(
            params={
                "id": notice_group_id,
                "name": user_group["name"],
                "bk_biz_id": user_group["bk_biz_id"],
                "duty_arranges": [{"users": [{"type": "user", "id": name} for name in owners]}],
                "alert_notice": DEFAULT_ALERT_NOTICE,
                "action_notice": DEFAULT_ACTION_NOTICE,
            }
        )
    else:
        MonitorApi.save_notice_group(
            params={
                "id": notice_group_id,
                "notice_receiver": [{"type": "user", "id": name} for name in owners],
                "bk_biz_id": bk_biz_id,
            }
        )


def apply_shared_remark_owner(handler, params: dict):
    """负责人变更同时刷新单集与组级已启用策略的通知组，并禁止清空启用中策略的负责人。"""
    remark_obj = handler._materialize_remark(params)
    owners = list(dict.fromkeys(params.get("owners") or []))
    bk_biz_id = handler._clustering_config.bk_biz_id
    if not remark_obj:
        remark_obj = ClusteringRemark(
            bk_biz_id=bk_biz_id,
            signature=params["signature"],
            origin_pattern=params.get("origin_pattern") or "",
            groups=params.get("groups") or {},
            group_hash=ClusteringRemark.convert_groups_to_groups_hash(params.get("groups") or {}),
            owners=owners,
        )
        remark_obj.save()
        return model_to_dict(remark_obj)

    with transaction.atomic():
        locked = ClusteringRemark.objects.select_for_update().get(pk=remark_obj.pk)
        enabled_group_bindings = list(
            ClusteringGroupPatternStrategy.objects.filter(remark_id=locked.pk, strategy_enabled=True)
        )
        if not owners and (enabled_group_bindings or (locked.strategy_id and locked.strategy_enabled)):
            raise ValidationError("该 Pattern 存在启用中的告警策略，不能清空负责人")
        locked.owners = owners
        locked.save(update_fields=["owners", "updated_at", "updated_by"])
        result = model_to_dict(locked)
        if owners:
            notice_group_ids = set()
            if locked.strategy_id and locked.strategy_enabled and locked.notice_group_id:
                notice_group_ids.add(locked.notice_group_id)
            for binding in enabled_group_bindings:
                if binding.notice_group_id:
                    notice_group_ids.add(binding.notice_group_id)
            for notice_group_id in notice_group_ids:
                _update_notice_group_receivers(notice_group_id, bk_biz_id, owners)
    return result
