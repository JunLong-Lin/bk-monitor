"""
幂等同步索引组聚类路由，并重跑失败或丢失的删组/退场清理。
"""

from django.conf import settings
from django.core.management.base import BaseCommand

from apps.log_clustering.handlers.group import (
    schedule_group_clustering_delete_cleanup,
    schedule_group_clustering_route_sync,
)
from apps.log_search.models import LogIndexSet, Space
from bkm_space.utils import space_uid_to_bk_biz_id


class Command(BaseCommand):
    help = "幂等同步索引组聚类路由并补跑失败清理"

    def add_arguments(self, parser):
        parser.add_argument("--group-ids", type=int, nargs="*", default=None)

    def handle(self, *args, **options):
        scheduled = 0
        group_ids = options.get("group_ids")
        if group_ids:
            groups = list(LogIndexSet.origin_objects.filter(is_group=True, index_set_id__in=group_ids))
            for group in groups:
                if group.is_deleted:
                    self._schedule_deleted_cleanup(group)
                else:
                    schedule_group_clustering_route_sync(
                        [group.index_set_id],
                        tenant_id=Space.get_tenant_id(space_uid=group.space_uid, is_need_default=False)
                        or settings.BK_APP_TENANT_ID,
                    )
                scheduled += 1
            self.stdout.write(self.style.SUCCESS(f"scheduled {scheduled} group clustering sync tasks"))
            return

        for group in LogIndexSet.objects.filter(is_group=True):
            tenant_id = Space.get_tenant_id(space_uid=group.space_uid, is_need_default=False) or settings.BK_APP_TENANT_ID
            schedule_group_clustering_route_sync([group.index_set_id], tenant_id=tenant_id)
            scheduled += 1

        for group in LogIndexSet.origin_objects.filter(is_group=True, is_deleted=True):
            self._schedule_deleted_cleanup(group)
            scheduled += 1
        self.stdout.write(self.style.SUCCESS(f"scheduled {scheduled} group clustering sync tasks"))

    @staticmethod
    def _schedule_deleted_cleanup(group):
        tenant_id = Space.get_tenant_id(space_uid=group.space_uid, is_need_default=False) or settings.BK_APP_TENANT_ID
        schedule_group_clustering_delete_cleanup(
            group.index_set_id,
            tenant_id,
            group.space_uid,
            space_uid_to_bk_biz_id(group.space_uid) or 0,
        )
