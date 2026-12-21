"""
索引组带签名条件时的聚类路由检索与直方图查询辅助。
"""

import copy

from apps.exceptions import ValidationError
from apps.log_clustering.constants import AGGS_FIELD_PREFIX, QUIX_SIGNATURE_FIELD, SIGNATURE_FIELD
from apps.log_clustering.handlers.group import GroupClusteringContext
from apps.log_clustering.handlers.group_pattern import GroupClusteredLogQuery
from apps.log_unifyquery.handler.field import UnifyQueryFieldHandler


def has_signature_condition(additions) -> bool:
    for item in additions or []:
        field = str(item.get("field") or item.get("key") or "")
        if field in (SIGNATURE_FIELD, QUIX_SIGNATURE_FIELD) or field.startswith(f"{AGGS_FIELD_PREFIX}_"):
            return True
    return False


def normalize_group_query_params(index_set, data: dict, context: GroupClusteringContext | None = None) -> dict:
    context = context or GroupClusteringContext(index_set)
    if context.M < 1:
        raise ValidationError("索引组暂无已接入聚类的有效子索引集")
    levels = {
        str((runtime.active_config or {}).get("distance_threshold", "")).replace(".", "")
        for runtime in context.effective_runtimes.values()
        if (runtime.active_config or {}).get("distance_threshold")
    }
    params = copy.deepcopy(data)
    additions = []
    for item in params.get("addition") or []:
        addition = copy.deepcopy(item)
        field = str(addition.get("field") or addition.get("key") or "")
        if field.startswith(f"{AGGS_FIELD_PREFIX}_"):
            level = field[len(AGGS_FIELD_PREFIX) + 1 :]
            if level not in levels:
                raise ValidationError("签名过滤条件与生效的聚类档位不一致")
            if "field" in addition or "key" not in addition:
                addition["field"] = SIGNATURE_FIELD
            else:
                addition["key"] = SIGNATURE_FIELD
        elif field in (SIGNATURE_FIELD, QUIX_SIGNATURE_FIELD):
            if "field" in addition or "key" not in addition:
                addition["field"] = SIGNATURE_FIELD
            else:
                addition["key"] = SIGNATURE_FIELD
        additions.append(addition)
    params["addition"] = additions
    return params


class GroupDateHistogramQuery(UnifyQueryFieldHandler):
    def init_base_dict(self):
        base_dict = super().init_base_dict()
        label = f"bklog_index_set_{self.index_set_ids[0]}_clustered"
        for query in base_dict.get("query_list") or []:
            query["table_id"] = label
        return base_dict


def search_group_clustered(index_set, data: dict):
    context = GroupClusteringContext(index_set)
    params = normalize_group_query_params(index_set, data, context=context)
    index_set_id = index_set.index_set_id
    params["index_set_ids"] = [index_set_id]
    if not params.get("bk_biz_id"):
        params["bk_biz_id"] = context.bk_biz_id or 0
    return GroupClusteredLogQuery(params).search()


def date_histogram_group_clustered(index_set, data: dict):
    context = GroupClusteringContext(index_set)
    params = normalize_group_query_params(index_set, data, context=context)
    index_set_id = index_set.index_set_id
    params["index_set_ids"] = [index_set_id]
    if not params.get("bk_biz_id"):
        params["bk_biz_id"] = context.bk_biz_id or 0
    return GroupDateHistogramQuery(params, allow_partial_results=True).date_histogram()
