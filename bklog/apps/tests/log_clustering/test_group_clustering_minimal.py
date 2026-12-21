import copy
from unittest.mock import MagicMock, patch

from django.test import TestCase

from apps.exceptions import ValidationError
from apps.log_clustering.constants import (
    GROUP_PATTERN_NOTICE_TEMPLATE,
    StrategiesType,
)
from apps.log_clustering.handlers.clustering_monitor import ClusteringMonitorHandler
from apps.log_clustering.handlers.group import (
    GroupClusteringConfigHandler,
    GroupClusteringContext,
    ensure_group_config,
    perform_group_clustering_sync,
    schedule_group_clustering_route_sync,
)
from apps.log_clustering.handlers.group_pattern import GroupPatternHandler
from apps.log_clustering.handlers.group_search import has_signature_condition, normalize_group_query_params
from apps.log_clustering.handlers.quix.cleanup import ClusteringAlertCleaner
from apps.log_clustering.models import (
    ClusteringGroupConfig,
    ClusteringGroupPatternStrategy,
    ClusteringRemark,
    ClusteringSubscription,
    LogClusteringRuntime,
    SignatureStrategySettings,
)
from apps.log_search.constants import IndexSetDataType
from apps.log_search.handlers.index_group import IndexGroupHandler
from apps.log_search.handlers.index_set import IndexSetHandler
from apps.log_search.models import LogIndexSet, LogIndexSetData, Scenario

GROUP_ID = 7001
GROUP_ID_2 = 7002
CHILD_A = 7101
CHILD_B = 7102
CHILD_C = 7103
SPACE_UID = "bkcc__999"
BIZ_ID = 999


def create_group(group_id=GROUP_ID, name=None):
    return LogIndexSet.objects.create(
        index_set_id=group_id,
        index_set_name=name or f"group-{group_id}",
        space_uid=SPACE_UID,
        scenario_id=Scenario.LOG,
        is_group=True,
        is_active=True,
    )


def create_child(child_id, active=True, rt_id=None):
    child = LogIndexSet.objects.create(
        index_set_id=child_id,
        index_set_name=f"child-{child_id}",
        space_uid=SPACE_UID,
        scenario_id=Scenario.LOG,
        is_group=False,
        is_active=active,
        time_field="dtEventTimeStamp",
    )
    LogIndexSetData.objects.create(
        index_set_id=child_id,
        result_table_id=rt_id or f"2_bklog.child_{child_id}",
        scenario_id=Scenario.LOG,
        bk_biz_id=BIZ_ID,
        type=IndexSetDataType.RESULT_TABLE.value,
        apply_status=LogIndexSetData.Status.NORMAL,
    )
    return child


def add_member(group_id, child_id):
    LogIndexSetData.objects.create(
        index_set_id=group_id,
        result_table_id=str(child_id),
        scenario_id=Scenario.LOG,
        bk_biz_id=BIZ_ID,
        type=IndexSetDataType.INDEX_SET.value,
        apply_status=LogIndexSetData.Status.NORMAL,
    )


def create_runtime(child_id, phase="running", result_mode="update_original", threshold="0.5"):
    table_id = f"2_bklog.child_{child_id}"
    return LogClusteringRuntime.objects.create(
        index_set_id=child_id,
        bk_biz_id=BIZ_ID,
        collector_config_id=1,
        table_id=table_id,
        bk_data_id=1,
        phase=phase,
        active_config={
            "distance_threshold": threshold,
            "input_mapping": {"log": "log"},
            "result_mode": result_mode,
        },
    )


class TestGroupClusteringRoute(TestCase):
    def setUp(self):
        self.group = create_group()
        self.child_a = create_child(CHILD_A)
        self.child_b = create_child(CHILD_B)
        self.child_c = create_child(CHILD_C)
        for child in (self.child_a, self.child_b, self.child_c):
            add_member(self.group.index_set_id, child.index_set_id)
        create_runtime(CHILD_A, result_mode="update_original")
        create_runtime(CHILD_B, phase="updating", result_mode="append")
        create_runtime(CHILD_C, phase="stopped")

    def test_context_counts_only_active_effective_children(self):
        LogIndexSet.objects.filter(index_set_id=CHILD_C).update(is_active=False)
        context = GroupClusteringContext(self.group)
        self.assertEqual(context.N, 2)
        self.assertEqual(context.M, 2)
        self.assertEqual(context.quix_child_ids, [CHILD_A, CHILD_B])
        self.assertEqual(context.clustered_origin(CHILD_A), f"2_bklog.child_{CHILD_A}")
        self.assertEqual(context.clustered_origin(CHILD_B), f"2_bklog.index_set_{CHILD_B}_clustered")
        self.assertEqual(context.pattern_origin(CHILD_A), f"2_bklog.index_set_{CHILD_A}_pattern")
        summary = context.summary()
        self.assertEqual(summary["total_child_count"], 2)
        self.assertEqual(summary["clustered_child_count"], 2)
        self.assertEqual(summary["effective_child_ids"], [CHILD_A, CHILD_B])

    @patch("apps.log_clustering.handlers.group.TransferApi.bulk_create_or_update_log_router")
    @patch(
        "apps.log_clustering.handlers.group.IndexSetHandler.get_rt_alias_settings",
        return_value=({f"2_bklog.child_{CHILD_A}": [{"field_name": "host", "query_alias": "host_alias"}]}, {}),
    )
    def test_sync_builds_group_routes_for_effective_children(self, mock_alias, mock_router):
        self.group.query_alias_settings = [{"field_name": "host", "query_alias": "host_alias"}]
        self.group.save(update_fields=["query_alias_settings"])
        perform_group_clustering_sync(GROUP_ID)

        calls = {call.args[0]["data_label"]: call.args[0] for call in mock_router.call_args_list}
        clustered = calls[f"bklog_index_set_{GROUP_ID}_clustered"]
        pattern = calls[f"bklog_index_set_{GROUP_ID}_pattern"]
        self.assertEqual((clustered["space_type"], clustered["space_id"]), ("bkcc", str(BIZ_ID)))
        clustered_by_table = {item["table_id"]: item for item in clustered["table_info"]}
        expected_clustered_a = f"bklog_index_set_{GROUP_ID}_c_{CHILD_A}_clustered.__default__"
        expected_clustered_b = f"bklog_index_set_{GROUP_ID}_c_{CHILD_B}_clustered.__default__"
        self.assertEqual(set(clustered_by_table), {expected_clustered_a, expected_clustered_b})
        self.assertEqual(clustered_by_table[expected_clustered_a]["origin_table_id"], f"2_bklog.child_{CHILD_A}")
        self.assertEqual(
            clustered_by_table[expected_clustered_b]["origin_table_id"],
            f"2_bklog.index_set_{CHILD_B}_clustered",
        )
        self.assertIn(
            {"field_name": "host", "query_alias": "host_alias"},
            clustered_by_table[expected_clustered_a]["query_alias_settings"],
        )
        self.assertIn(
            {"field_name": "__log_signature", "query_alias": "signature"},
            clustered_by_table[expected_clustered_a]["query_alias_settings"],
        )
        pattern_tables = {item["table_id"]: item for item in pattern["table_info"]}
        self.assertEqual(
            set(pattern_tables),
            {
                f"bklog_index_set_{GROUP_ID}_c_{CHILD_A}_pattern.__default__",
                f"bklog_index_set_{GROUP_ID}_c_{CHILD_B}_pattern.__default__",
            },
        )
        self.assertEqual(
            pattern_tables[f"bklog_index_set_{GROUP_ID}_c_{CHILD_A}_pattern.__default__"]["origin_table_id"],
            f"2_bklog.index_set_{CHILD_A}_pattern",
        )

    @patch("apps.log_clustering.handlers.group.TransferApi.bulk_create_or_update_log_router")
    @patch(
        "apps.log_clustering.handlers.group.IndexSetHandler.get_rt_alias_settings",
        side_effect=RuntimeError("mapping unavailable"),
    )
    def test_sync_alias_resolution_failure_keeps_configured_aliases(self, mock_alias, mock_router):
        self.group.query_alias_settings = [{"field_name": "host", "query_alias": "host_alias"}]
        self.group.save(update_fields=["query_alias_settings"])
        perform_group_clustering_sync(GROUP_ID)

        calls = {call.args[0]["data_label"]: call.args[0] for call in mock_router.call_args_list}
        clustered = calls[f"bklog_index_set_{GROUP_ID}_clustered"]
        aliases = clustered["table_info"][0]["query_alias_settings"]
        self.assertEqual(
            aliases,
            [
                {"field_name": "__log_signature", "query_alias": "signature"},
                {"field_name": "host", "query_alias": "host_alias"},
            ],
        )

    def test_update_group_alias_schedules_clustering_and_normal_route_sync(self):
        with (
            patch("apps.log_search.handlers.index_set.IndexSetHandler.get_rt_alias_settings", return_value=({}, {})),
            patch(
                "apps.log_search.handlers.index_set.BaseIndexSetHandler.schedule_sync_router_by_ids"
            ) as mock_normal_sync,
            patch("apps.log_clustering.handlers.group.schedule_group_clustering_route_sync") as mock_group_sync,
        ):
            IndexSetHandler(index_set_id=GROUP_ID).update_alias_settings(
                [{"field_name": "host", "query_alias": "host_alias"}]
            )

        self.assertEqual(
            IndexSetHandler(index_set_id=GROUP_ID).data.query_alias_settings,
            [{"field_name": "host", "query_alias": "host_alias"}],
        )
        mock_normal_sync.assert_called_once_with([GROUP_ID])
        mock_group_sync.assert_called_once_with([GROUP_ID])

    def test_ensure_group_config_revives_soft_deleted_config(self):
        config = ClusteringGroupConfig.objects.create(
            index_set_id=GROUP_ID, bk_biz_id=BIZ_ID, related_space_pre_bk_biz_id=BIZ_ID, group_fields=["service"]
        )
        config.delete()
        self.assertFalse(ClusteringGroupConfig.objects.filter(index_set_id=GROUP_ID).exists())

        revived = ensure_group_config(self.group)
        self.assertEqual(revived.pk, config.pk)
        self.assertFalse(revived.is_deleted)
        self.assertEqual(revived.group_fields, ["service"])

    @patch("apps.log_clustering.tasks.group.sync_group_clustering_routes.delay")
    def test_sync_command_reschedules_deleted_group(self, mock_delay):
        from io import StringIO

        from django.core.management import call_command

        self.group.delete()
        with self.captureOnCommitCallbacks(execute=True):
            call_command("sync_group_clustering_routes", stdout=StringIO())

        mock_delay.assert_called_once()
        args = mock_delay.call_args.args
        self.assertEqual(args[:4], (GROUP_ID, "system", SPACE_UID, BIZ_ID))
        self.assertTrue(args[4])

    def test_m_zero_cleans_alerts_before_routes(self):
        LogClusteringRuntime.objects.filter(index_set_id__in=[CHILD_A, CHILD_B]).update(phase="stopped")
        config = ClusteringGroupConfig.objects.create(
            index_set_id=GROUP_ID,
            bk_biz_id=BIZ_ID,
            related_space_pre_bk_biz_id=BIZ_ID,
            new_cls_strategy_enable=True,
            normal_strategy_enable=True,
        )
        SignatureStrategySettings.objects.create(
            index_set_id=GROUP_ID,
            strategy_type=StrategiesType.NEW_CLS_strategy,
            signature="",
            strategy_id=501,
            bk_biz_id=BIZ_ID,
        )
        SignatureStrategySettings.objects.create(
            index_set_id=GROUP_ID,
            strategy_type=StrategiesType.NORMAL_STRATEGY,
            signature="",
            strategy_id=502,
            bk_biz_id=BIZ_ID,
        )
        remark = ClusteringRemark.objects.create(bk_biz_id=BIZ_ID, signature="sig_shared", group_hash="h")
        ClusteringGroupPatternStrategy.objects.create(
            index_set_id=GROUP_ID, remark_id=remark.id, strategy_id=503, strategy_enabled=True
        )
        ClusteringSubscription.objects.create(
            space_uid=SPACE_UID, index_set_id=GROUP_ID, title="t", receivers=[], managers=[], frequency={}
        )

        events = []

        def delete_strategy(params):
            events.append(("delete", params["ids"][0]))

        def clean_router(params):
            events.append(("clean", params["data_label"]))
            return {}

        with (
            patch(
                "apps.log_clustering.handlers.quix.cleanup.MonitorApi.delete_alarm_strategy_v3",
                side_effect=delete_strategy,
            ),
            patch("apps.log_clustering.handlers.group.TransferApi.clean_log_router", side_effect=clean_router),
        ):
            perform_group_clustering_sync(GROUP_ID)

        delete_positions = [index for index, item in enumerate(events) if item[0] == "delete"]
        clean_positions = [index for index, item in enumerate(events) if item[0] == "clean"]
        self.assertEqual({item[1] for item in events if item[0] == "delete"}, {501, 502, 503})
        self.assertTrue(delete_positions and clean_positions)
        self.assertLess(max(delete_positions), min(clean_positions))
        self.assertEqual(
            [item[1] for item in events if item[0] == "clean"],
            [f"bklog_index_set_{GROUP_ID}_clustered", f"bklog_index_set_{GROUP_ID}_pattern"],
        )
        self.assertFalse(SignatureStrategySettings.objects.filter(index_set_id=GROUP_ID, strategy_id__gt=0).exists())
        self.assertFalse(ClusteringGroupPatternStrategy.objects.filter(index_set_id=GROUP_ID).exists())
        self.assertFalse(ClusteringSubscription.objects.filter(index_set_id=GROUP_ID).exists())
        config.refresh_from_db()
        self.assertEqual((config.new_cls_strategy_enable, config.normal_strategy_enable), (False, False))
        remark.refresh_from_db()
        self.assertEqual((remark.strategy_id, remark.is_deleted), (0, False))

    @patch("apps.log_clustering.handlers.group.TransferApi.clean_log_router", return_value={})
    @patch("apps.log_clustering.handlers.quix.cleanup.MonitorApi.delete_alarm_strategy_v3")
    def test_deleted_group_cleanup_uses_snapshot(self, mock_delete, mock_clean):
        ClusteringGroupConfig.objects.create(index_set_id=GROUP_ID, bk_biz_id=BIZ_ID)
        SignatureStrategySettings.objects.create(
            index_set_id=GROUP_ID,
            strategy_type=StrategiesType.NEW_CLS_strategy,
            signature="",
            strategy_id=601,
            bk_biz_id=BIZ_ID,
        )
        LogIndexSetData.objects.filter(index_set_id=GROUP_ID).delete()
        self.group.delete()

        perform_group_clustering_sync(GROUP_ID, "system", SPACE_UID, BIZ_ID, clean_all=True)

        mock_delete.assert_called_once_with(params={"bk_biz_id": BIZ_ID, "ids": [601]})
        self.assertEqual(
            [call.args[0]["data_label"] for call in mock_clean.call_args_list],
            [
                f"bklog_index_set_{GROUP_ID}",
                f"bklog_index_set_{GROUP_ID}_analysis",
                f"bklog_index_set_{GROUP_ID}_clustered",
                f"bklog_index_set_{GROUP_ID}_pattern",
            ],
        )
        self.assertFalse(ClusteringGroupConfig.objects.filter(index_set_id=GROUP_ID).exists())

    @patch("apps.log_clustering.tasks.group.sync_group_clustering_routes.delay")
    def test_delete_index_group_schedules_cleanup_after_commit(self, mock_delay):
        with self.captureOnCommitCallbacks(execute=True):
            IndexGroupHandler(index_set_id=GROUP_ID).delete_index_group()

        self.assertFalse(LogIndexSet.objects.filter(index_set_id=GROUP_ID).exists())
        mock_delay.assert_called_once()
        args = mock_delay.call_args.args
        self.assertEqual(args[:3], (GROUP_ID, "system", SPACE_UID))
        self.assertEqual(args[3:], (BIZ_ID, True))

    def test_child_stop_and_start_schedule_parent_sync(self):
        with patch("apps.log_clustering.handlers.group.schedule_group_clustering_route_sync") as mock_schedule:
            IndexSetHandler(index_set_id=CHILD_A).stop()
            IndexSetHandler(index_set_id=CHILD_A).start()
        self.assertEqual(mock_schedule.call_count, 2)
        self.assertTrue(all(call.args[0] == [GROUP_ID] for call in mock_schedule.call_args_list))

    def test_schedule_group_route_sync_dispatches_on_commit(self):
        with patch("apps.log_clustering.tasks.group.sync_group_clustering_routes.delay") as mock_delay:
            with self.captureOnCommitCallbacks(execute=True):
                schedule_group_clustering_route_sync([GROUP_ID], tenant_id="system")
        mock_delay.assert_called_once_with(GROUP_ID, "system")

    def test_group_config_summary(self):
        config = ClusteringGroupConfig.objects.create(
            index_set_id=GROUP_ID,
            bk_biz_id=BIZ_ID,
            related_space_pre_bk_biz_id=BIZ_ID,
            group_fields=["service"],
            new_cls_strategy_enable=True,
        )
        payload = GroupClusteringConfigHandler(GROUP_ID).retrieve()
        self.assertTrue(payload["is_group"])
        self.assertTrue(payload["access_finished"])
        self.assertEqual(payload["group_fields"], ["service"])
        self.assertTrue(payload["new_cls_strategy_enable"])
        self.assertEqual(payload["group_summary"]["clustered_child_count"], 2)
        self.assertEqual(GroupClusteringConfigHandler(GROUP_ID).get_access_status()["status"], "finished")
        config.is_deleted = False


class TestGroupPatternQuery(TestCase):
    def setUp(self):
        self.group = create_group()
        create_child(CHILD_A)
        create_child(CHILD_B)
        add_member(GROUP_ID, CHILD_A)
        add_member(GROUP_ID, CHILD_B)
        create_runtime(CHILD_A)
        create_runtime(CHILD_B, phase="updating")
        self.config = ClusteringGroupConfig.objects.create(
            index_set_id=GROUP_ID, bk_biz_id=BIZ_ID, related_space_pre_bk_biz_id=BIZ_ID, group_fields=["service"]
        )
        self.remark = ClusteringRemark.objects.create(
            bk_biz_id=BIZ_ID,
            signature="sig_a",
            origin_pattern="p [NUMBER]",
            groups={"service": "api"},
            group_hash=ClusteringRemark.convert_groups_to_groups_hash({"service": "api"}),
            remark=[{"remark": "r"}],
            owners=["alice"],
        )
        ClusteringGroupPatternStrategy.objects.create(
            index_set_id=GROUP_ID, remark_id=self.remark.id, strategy_id=701, strategy_enabled=True
        )
        self.query = {
            "start_time": "2026-07-04 14:21:32",
            "end_time": "2026-07-11 14:21:32",
            "time_range": "customized",
            "keyword": "*",
            "pattern_level": "05",
            "show_new_pattern": False,
            "year_on_year_hour": 0,
            "group_by": ["service"],
            "size": 100,
            "remark_config": "all",
            "owner_config": "all",
            "owners": [],
            "addition": [{"field": "__dist_05", "operator": "is not", "value": ""}],
            "bk_biz_id": BIZ_ID,
        }

    @patch("apps.log_clustering.handlers.pattern.MonitorApi.search_alert", return_value={"alerts": [], "total": 0})
    @patch("apps.log_clustering.handlers.quix.query.UnifyQueryApi.query_ts_raw")
    @patch("apps.log_clustering.handlers.group_pattern.GroupPatternHandler._get_new_class", return_value=set())
    @patch("apps.log_clustering.handlers.group_pattern.GroupPatternHandler._build_group_query")
    def test_group_pattern_search_merges_counts_and_reads_group_binding(
        self, mock_build, mock_new_class, mock_lookup, mock_alert
    ):
        mock_query = MagicMock()
        mock_query.query_pattern.return_value = [
            {"key": "sig_a", "doc_count": 6, "group": "api"},
            {"key": "sig_b", "doc_count": 4, "group": "api"},
        ]
        mock_build.return_value = mock_query
        mock_lookup.return_value = {
            "list": [
                {"signature": "sig_a", "pattern": "p [NUMBER]", "dtEventTimeStamp": "1"},
                {"signature": "sig_b", "pattern": "q", "dtEventTimeStamp": "2"},
            ]
        }
        handler = GroupPatternHandler(GROUP_ID, copy.deepcopy(self.query))
        rows = handler.pattern_search()

        self.assertEqual([row["signature"] for row in rows], ["sig_a", "sig_b"])
        self.assertAlmostEqual(rows[0]["percentage"], 60.0)
        self.assertAlmostEqual(rows[1]["percentage"], 40.0)
        self.assertEqual(rows[0]["pattern"], "p [NUMBER]")
        self.assertEqual(rows[0]["owners"], ["alice"])
        self.assertEqual((rows[0]["strategy_id"], rows[0]["strategy_enabled"]), (701, True))
        lookup_conditions = mock_lookup.call_args.args[0]["query_list"][0]["conditions"]["field_list"]
        self.assertEqual(lookup_conditions[0]["value"], [str(CHILD_A), str(CHILD_B)])

    @patch("apps.log_clustering.handlers.group_pattern.GroupPatternHandler._build_group_query")
    def test_group_pattern_rejects_unavailable_level_without_query(self, mock_build):
        query = copy.deepcopy(self.query)
        query["pattern_level"] = "09"
        rows = GroupPatternHandler(GROUP_ID, query).pattern_search()
        self.assertEqual(rows, [])
        mock_build.assert_not_called()

    @patch(
        "apps.utils.local.get_local_param",
        side_effect=lambda key, default=None: "Asia/Shanghai" if key == "time_zone" else default,
    )
    @patch("apps.log_clustering.handlers.group_pattern.GroupPatternHandler._signature_patterns", return_value=[])
    @patch("apps.log_clustering.handlers.group_pattern.GroupPatternHandler._get_new_class", return_value=set())
    @patch("apps.log_clustering.handlers.group_pattern.GroupPatternHandler._build_group_query")
    def test_group_pattern_year_on_year_partial_clears_comparison(
        self, mock_build, mock_new_class, mock_patterns, mock_timezone
    ):
        query = copy.deepcopy(self.query)
        query["year_on_year_hour"] = 1
        main_query = MagicMock(is_partial=False)
        main_query.query_pattern.return_value = [{"key": "sig_a", "doc_count": 4, "group": "api"}]
        compare_query = MagicMock(is_partial=True)
        compare_query.query_pattern.return_value = [{"key": "sig_a", "doc_count": 2, "group": "api"}]
        mock_build.side_effect = [main_query, compare_query]

        rows = GroupPatternHandler(GROUP_ID, query).pattern_search()

        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["signature"], "sig_a")
        self.assertIsNone(rows[0]["year_on_year_count"])
        self.assertIsNone(rows[0]["year_on_year_percentage"])

    @patch("apps.log_clustering.handlers.group_pattern.GroupClusteredLogQuery")
    def test_fill_origin_logs_uses_child_log_path(self, mock_query_cls):
        fake = MagicMock()
        fake.base_dict = {"query_list": [{}]}
        fake.query_ts_raw.return_value = {
            "list": [
                {
                    "signature": "sig_a",
                    "log": "hello-a",
                    "__result_table": f"bklog_index_set_{GROUP_ID}_c_{CHILD_A}_clustered.__default__",
                }
            ]
        }
        fake._deal_query_result.side_effect = lambda result: {"origin_log_list": result["list"]}
        mock_query_cls.return_value = fake
        handler = GroupPatternHandler(GROUP_ID, copy.deepcopy(self.query))
        rows = [
            {"signature": "sig_a", "group": ["api"], "origin_log": ""},
            {"signature": "sig_b", "group": ["api"], "origin_log": ""},
        ]
        handler._fill_origin_logs(rows)
        self.assertEqual(rows[0]["origin_log"], "hello-a")
        self.assertEqual(rows[1]["origin_log"], "")

    def test_shared_owner_update_syncs_enabled_group_notice_group(self):
        handler = GroupPatternHandler(GROUP_ID, copy.deepcopy(self.query))
        handler._group_pattern_binding = lambda remark_id: ClusteringGroupPatternStrategy.objects.get(
            index_set_id=GROUP_ID, remark_id=remark_id
        )
        ClusteringGroupPatternStrategy.objects.filter(index_set_id=GROUP_ID).update(notice_group_id=801)
        with patch("apps.log_clustering.handlers.group_pattern._update_notice_group_receivers") as mock_notice:
            handler.set_clustering_owner(
                {
                    "signature": "sig_a",
                    "origin_pattern": "p [NUMBER]",
                    "groups": {"service": "api"},
                    "owners": ["bob"],
                }
            )
        self.remark.refresh_from_db()
        self.assertEqual(self.remark.owners, ["bob"])
        mock_notice.assert_called_once_with(801, BIZ_ID, ["bob"])

    def test_cannot_clear_owner_when_group_strategy_enabled(self):
        handler = GroupPatternHandler(GROUP_ID, copy.deepcopy(self.query))
        with self.assertRaises(ValidationError):
            handler.set_clustering_owner(
                {
                    "signature": "sig_a",
                    "origin_pattern": "p [NUMBER]",
                    "groups": {"service": "api"},
                    "owners": [],
                }
            )
        self.remark.refresh_from_db()
        self.assertEqual(self.remark.owners, ["alice"])

    def test_search_helpers_normalize_group_signature_conditions(self):
        additions = [{"field": "__dist_05", "operator": "is", "value": ["sig"]}]
        self.assertTrue(has_signature_condition(additions))
        normalized = normalize_group_query_params(self.group, {"addition": additions, "bk_biz_id": BIZ_ID})
        self.assertEqual(normalized["addition"][0]["field"], "signature")
        with self.assertRaises(ValidationError):
            normalize_group_query_params(
                self.group, {"addition": [{"field": "__dist_07", "operator": "is", "value": ["sig"]}]}
            )


class TestGroupMonitor(TestCase):
    def setUp(self):
        self.group = create_group()
        create_child(CHILD_A)
        add_member(GROUP_ID, CHILD_A)
        create_runtime(CHILD_A)
        self.config = ClusteringGroupConfig.objects.create(
            index_set_id=GROUP_ID,
            bk_biz_id=BIZ_ID,
            related_space_pre_bk_biz_id=BIZ_ID,
            group_fields=["service"],
        )
        self.toggle_patcher = patch(
            "apps.log_clustering.handlers.clustering_monitor.FeatureToggleObject.toggle",
            return_value=MagicMock(feature_config={"agg_interval": 60}),
        )
        self.toggle_patcher.start()
        self.addCleanup(self.toggle_patcher.stop)

    @patch("apps.log_clustering.handlers.clustering_monitor.MonitorApi.save_alarm_strategy_v3")
    def test_group_new_cls_strategy_uses_group_route_and_config(self, mock_save):
        mock_save.return_value = {"id": 901}
        handler = ClusteringMonitorHandler(GROUP_ID)
        handler.create_or_update_clustering_strategy(
            StrategiesType.NEW_CLS_strategy,
            {"level": 2, "user_groups": [77], "interval": 30, "threshold": 1},
        )
        params = mock_save.call_args.kwargs["params"]
        query = params["items"][0]["query_configs"][0]
        self.assertEqual(query["index_set_id"], GROUP_ID)
        self.assertEqual(query["result_table_id"], "")
        self.assertEqual(query["agg_dimension"], ["signature", "service"])
        self.assertIn(f"LogClustering/Count/{GROUP_ID}", params["labels"])
        self.config.refresh_from_db()
        self.assertTrue(self.config.new_cls_strategy_enable)
        binding = SignatureStrategySettings.objects.get(
            index_set_id=GROUP_ID, strategy_type=StrategiesType.NEW_CLS_strategy
        )
        self.assertEqual(binding.strategy_id, 901)

    @patch("apps.log_clustering.handlers.clustering_monitor.MonitorApi.delete_alarm_strategy_v3")
    @patch("apps.log_clustering.handlers.clustering_monitor.MonitorApi.save_alarm_strategy_v3")
    def test_group_normal_strategy_and_delete(self, mock_save, mock_delete):
        mock_save.return_value = {"id": 902}
        handler = ClusteringMonitorHandler(GROUP_ID)
        handler.create_or_update_clustering_strategy(
            StrategiesType.NORMAL_STRATEGY,
            {"level": 2, "user_groups": [77], "sensitivity": 5},
        )
        params = mock_save.call_args.kwargs["params"]
        query = params["items"][0]["query_configs"][0]
        self.assertEqual(query["agg_dimension"], ["signature"])
        self.assertEqual(query["index_set_id"], GROUP_ID)
        self.config.refresh_from_db()
        self.assertTrue(self.config.normal_strategy_enable)

        handler.delete_strategy(StrategiesType.NORMAL_STRATEGY)
        mock_delete.assert_called_once_with(params={"bk_biz_id": BIZ_ID, "ids": [902]})
        self.config.refresh_from_db()
        self.assertFalse(self.config.normal_strategy_enable)

    def test_group_strategy_requires_effective_child(self):
        LogClusteringRuntime.objects.filter(index_set_id=CHILD_A).update(phase="stopped")
        handler = ClusteringMonitorHandler(GROUP_ID)
        with self.assertRaises(ValidationError):
            handler.create_or_update_clustering_strategy(
                StrategiesType.NEW_CLS_strategy, {"level": 2, "user_groups": [77], "interval": 30, "threshold": 1}
            )

    @patch("apps.log_clustering.handlers.clustering_monitor.MonitorUtils.save_notice_group", return_value={"id": 811})
    @patch("apps.log_clustering.handlers.clustering_monitor.MonitorApi.search_alarm_strategy_v3")
    @patch("apps.log_clustering.handlers.clustering_monitor.MonitorApi.search_user_groups", return_value=[{"id": 811}])
    @patch("apps.log_clustering.handlers.clustering_monitor.MonitorApi.save_alarm_strategy_v3")
    def test_group_pattern_strategy_isolated_from_shared_remark(
        self, mock_save, mock_groups, mock_search, mock_save_notice
    ):
        mock_save.return_value = {"id": 1001}
        remark = ClusteringRemark.objects.create(
            bk_biz_id=BIZ_ID,
            signature="sig_pattern",
            origin_pattern="p",
            groups={"service": "api"},
            group_hash=ClusteringRemark.convert_groups_to_groups_hash({"service": "api"}),
            owners=["alice"],
        )
        handler = ClusteringMonitorHandler(GROUP_ID)
        result = handler.create_or_update_pattern_strategy(
            {
                "signature": "sig_pattern",
                "origin_pattern": "p",
                "groups": {"service": "api"},
                "strategy_enabled": True,
            }
        )
        self.assertEqual(result, {"strategy_id": 1001})
        params = mock_save.call_args.kwargs["params"]
        query = params["items"][0]["query_configs"][0]
        self.assertEqual(query["index_set_id"], GROUP_ID)
        self.assertEqual(query["result_table_id"], "")
        self.assertIn(f"LogClustering/Count/{GROUP_ID}", params["labels"])
        self.assertEqual(params["notice"]["config"]["template"][0]["message_tmpl"], GROUP_PATTERN_NOTICE_TEMPLATE)
        remark.refresh_from_db()
        self.assertEqual((remark.strategy_id, remark.strategy_enabled), (0, False))
        binding = ClusteringGroupPatternStrategy.objects.get(index_set_id=GROUP_ID, remark_id=remark.id)
        self.assertEqual((binding.strategy_id, binding.strategy_enabled), (1001, True))

        mock_search.return_value = {"strategy_config_list": [{"id": 1001}]}
        mock_save.return_value = {"id": 1001}
        handler.create_or_update_pattern_strategy(
            {
                "signature": "sig_pattern",
                "origin_pattern": "p",
                "groups": {"service": "api"},
                "strategy_enabled": False,
            }
        )
        binding.refresh_from_db()
        self.assertFalse(binding.strategy_enabled)
        remark.refresh_from_db()
        self.assertEqual(remark.strategy_id, 0)
        self.assertFalse(mock_save.call_args.kwargs["params"]["is_enabled"])

    @patch("apps.log_clustering.handlers.clustering_monitor.MonitorApi.delete_alarm_strategy_v3")
    @patch("apps.log_clustering.handlers.group.TransferApi.clean_log_router", return_value={})
    def test_cleaner_only_touches_group_bindings_not_shared_remark(self, mock_clean, mock_delete):
        remark = ClusteringRemark.objects.create(
            bk_biz_id=BIZ_ID, signature="sig", group_hash="h", strategy_id=1201, strategy_enabled=True
        )
        ClusteringGroupPatternStrategy.objects.create(
            index_set_id=GROUP_ID, remark_id=remark.id, strategy_id=1202, strategy_enabled=True
        )
        self.config.new_cls_strategy_enable = True
        self.config.save(update_fields=["new_cls_strategy_enable"])
        cleaner = ClusteringAlertCleaner(GROUP_ID, is_group=True, bk_biz_id=BIZ_ID)
        cleaner.run()
        mock_delete.assert_called_once_with(params={"bk_biz_id": BIZ_ID, "ids": [1202]})
        remark.refresh_from_db()
        self.assertEqual((remark.strategy_id, remark.strategy_enabled), (1201, True))
        self.assertFalse(ClusteringGroupPatternStrategy.objects.filter(index_set_id=GROUP_ID).exists())
        self.config.refresh_from_db()
        self.assertFalse(self.config.new_cls_strategy_enable)
