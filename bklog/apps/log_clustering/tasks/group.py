"""
索引组聚类路由同步、删组清理与失败重试的异步任务。
"""

from apps.log_clustering.handlers.group import perform_group_clustering_sync
from apps.utils.task import high_priority_task


@high_priority_task(
    ignore_result=True,
    autoretry_for=(Exception,),
    retry_backoff=True,
    retry_kwargs={"max_retries": 5},
)
def sync_group_clustering_routes(
    group_id: int,
    tenant_id: str | None = None,
    space_uid: str | None = None,
    bk_biz_id: int | None = None,
    clean_all: bool = False,
):
    perform_group_clustering_sync(group_id, tenant_id, space_uid, bk_biz_id, clean_all)
