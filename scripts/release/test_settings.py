"""Check the administrator audit against incomplete production setups."""

from copy import deepcopy
import argparse
import json
from pathlib import Path
import unittest
from unittest.mock import patch

import check_settings
import release


class SettingsTests(unittest.TestCase):
    def setUp(self):
        self.bypass = [
            dict(release.ADMIN_BYPASS)
        ]
        self.values = {
            "git/matching-refs/tags/release-publish-": [],
            "environments/release": {
                "deployment_branch_policy": {
                    "protected_branches": False,
                    "custom_branch_policies": True,
                },
                "protection_rules": [{"type": "branch_policy"}],
            },
            "immutable-releases": {"enabled": True},
            "rulesets/1": {"bypass_actors": self.bypass},
            "rulesets/2": {
                "conditions": {
                    "ref_name": {
                        "include": ["refs/tags/release-publish-*"],
                        "exclude": [],
                    }
                },
                "rules": [{"type": "creation"}],
                "bypass_actors": self.bypass,
            },
            "rulesets/3": {
                "conditions": {
                    "ref_name": {
                        "include": ["refs/tags/release-publish-*"],
                        "exclude": [],
                    }
                },
                "rules": [{"type": "update"}, {"type": "deletion"}],
                "bypass_actors": [],
            },
            "actions/policies/4": {
                "conditions": {
                    "workflow_path": {
                        "include": [
                            ".github/workflows/label-release-notes.yml",
                            ".github/workflows/call_jira_sync.yml",
                        ],
                        "exclude": [],
                    }
                },
                "rules": [
                    {
                        "type": "restrict_action_events",
                        "parameters": {
                            "allowed_events": [
                                "pull_request_target",
                                "merge_group",
                                "workflow_call",
                                "workflow_dispatch",
                            ]
                        },
                    }
                ],
            },
        }
        self.lists = {
            "environments/release/deployment-branch-policies": [
                {"type": "branch", "name": "master"},
                {"type": "branch", "name": "branch-3.29.x"},
                {"type": "tag", "name": "release-publish-*"},
            ],
            "environments/release/secrets": [
                {"name": name}
                for name in (
                    "GPG_PRIVATE_KEY",
                    "GPG_PASSPHRASE",
                    "PUBLISHER_TOKEN",
                )
            ],
            "rules/branches/master": [
                {"type": "pull_request", "ruleset_id": 1},
                {"type": "merge_queue", "parameters": {
                    "max_entries_to_build": 1, "max_entries_to_merge": 1,
                    "check_response_timeout_minutes": 360,
                }},
                {"type": "required_status_checks", "parameters": {
                    "required_status_checks": [{
                        "context": "Release queue validation",
                        "integration_id": 15368,
                    }],
                }}
            ],
            "rules/branches/branch-3.29.x": [
                {"type": "pull_request", "ruleset_id": 1},
                {"type": "merge_queue", "parameters": {
                    "max_entries_to_build": 1, "max_entries_to_merge": 1,
                    "check_response_timeout_minutes": 360,
                }},
                {"type": "required_status_checks", "parameters": {
                    "required_status_checks": [{
                        "context": "Release queue validation",
                        "integration_id": 15368,
                    }],
                }}
            ],
            "rulesets?includes_parents=true": [
                {"id": 2, "target": "tag", "enforcement": "active"},
                {"id": 3, "target": "tag", "enforcement": "active"},
            ],
            "actions/policies": [
                {"id": 4, "source_type": "Repository", "enforcement": "active"}
            ],
        }

    def audit(self, inherited=None, publisher_actors=()):
        with (
            patch.object(
                release,
                "api",
                side_effect=lambda path, **_: deepcopy(self.values[path]),
            ) as api,
            patch.object(
                release,
                "pages",
                side_effect=lambda path, key=None: deepcopy(self.lists[path]),
            ),
            patch.object(release, "gh", return_value=inherited) as gh,
        ):
            errors = check_settings.check(["master", "branch-3.29.x"], publisher_actors)
        if inherited is None:
            gh.assert_not_called()
        else:
            gh.assert_called_once_with("https://api.github.com/orgs/scylladb/actions/policies/5")
        # The audit uses read-only calls and never a payload or method override.
        self.assertTrue(
            all(
                len(call.args) == 1 and set(call.kwargs) <= {"missing_ok"}
                for call in api.call_args_list
            )
        )
        return errors

    def test_each_publication_ref_creation_rule_requires_admin_bypass(self):
        self.lists["rulesets?includes_parents=true"].append(
            {"id": 6, "target": "tag", "enforcement": "active"})
        self.values["rulesets/6"] = deepcopy(self.values["rulesets/2"])
        self.values["rulesets/6"]["bypass_actors"] = []
        self.assertIn("every matching ruleset", "\n".join(self.audit()))

    def test_explicit_publisher_creation_bypass_is_optional_and_exact(self):
        for kind in ("Team", "Integration"):
            with self.subTest(kind=kind):
                actor = check_settings.publisher_actor(f"{kind}:42")
                self.values["rulesets/2"]["bypass_actors"] = [
                    dict(release.ADMIN_BYPASS), actor,
                ]
                self.assertTrue(self.audit())
                self.assertEqual(self.audit(publisher_actors=[actor]), [])
                other = check_settings.publisher_actor(f"{kind}:43")
                self.assertTrue(self.audit(publisher_actors=[other]))
                self.values["rulesets/3"]["bypass_actors"] = [actor]
                self.assertIn("without bypass", "\n".join(
                    self.audit(publisher_actors=[actor])))
                self.values["rulesets/3"]["bypass_actors"] = []

    def test_publisher_actor_rejects_broad_roles_and_invalid_ids(self):
        for value in ("RepositoryRole:4", "Team:0", "Team:-1", "Team:x", "User:42"):
            with self.subTest(value=value):
                with self.assertRaises(argparse.ArgumentTypeError):
                    check_settings.publisher_actor(value)

    def test_unsupported_native_queue_branch_is_rejected(self):
        self.lists["environments/release/deployment-branch-policies"].append(
            {"type": "branch", "name": "branch-next/stable"})
        self.lists["rules/branches/branch-next%2Fstable"] = self.lists["rules/branches/master"]
        self.assertIn("untrusted or wildcard", "\n".join(self.audit()))

    def test_queue_timeout_covers_validation_and_required_app_is_exact(self):
        rule = self.lists["rules/branches/master"][1]
        rule["parameters"]["check_response_timeout_minutes"] = 180
        self.assertIn("240 minutes", "\n".join(self.audit()))
        rule["parameters"]["check_response_timeout_minutes"] = 360
        check = self.lists["rules/branches/master"][2]
        check["parameters"]["required_status_checks"][0]["integration_id"] = 42
        self.assertIn("Require Release queue", "\n".join(self.audit()))

    def test_existing_legacy_tags_cannot_lose_their_protection(self):
        self.lists["rulesets?includes_parents=true"] = []
        self.values["git/matching-refs/tags/release-publish-"] = [
            {"ref": "refs/tags/release-publish-existing"}
        ]
        self.assertIn("against updates and deletions", "\n".join(self.audit()))

    def test_missing_immutability_is_reported_with_other_missing_settings(self):
        self.values["immutable-releases"] = None
        self.lists["rules/branches/branch-3.29.x"] = []
        errors = "\n".join(self.audit())
        self.assertIn("Enable immutable", errors)
        self.assertIn("Protect branch-3.29.x", errors)

    def test_labeler_needs_manual_dispatch_permission(self):
        self.values["actions/policies/4"]["rules"][0]["parameters"]["allowed_events"] = ["pull_request_target", "merge_group", "workflow_call"]
        errors = "\n".join(self.audit())
        self.assertIn("blocks required events", errors)
        self.assertIn("label-release-notes.yml", errors)

    def test_labeler_requires_queue_and_reusable_workflow_events(self):
        events = self.values["actions/policies/4"]["rules"][0]["parameters"]["allowed_events"]
        for event in ("merge_group", "workflow_call"):
            with self.subTest(event=event):
                events.remove(event)
                self.assertIn("blocks required events", "\n".join(self.audit()))
                events.append(event)

    def test_bookkeeping_policy_template_allows_required_events(self):
        self.values["actions/policies/4"] = json.loads(
            Path(__file__).with_name("bookkeeping-policy.json").read_text()
        )
        self.assertEqual(self.audit(), [])

    def test_applicable_inherited_policy_cannot_be_ignored(self):
        self.lists["actions/policies"].append({
            "id": 5, "source_type": "Organization", "enforcement": "active",
            "_links": {"self": {"href": "https://api.github.com/orgs/scylladb/actions/policies/5"}},
        })
        policy = deepcopy(self.values["actions/policies/4"])
        policy["conditions"]["workflow_path"]["include"] = ["~ALL"]
        policy["rules"][0]["parameters"]["allowed_events"] = ["pull_request"]
        errors = "\n".join(self.audit(policy))
        self.assertIn("policy 5 blocks required events", errors)

    def test_second_repository_policy_can_block_permitted_events(self):
        self.lists["actions/policies"].append({
            "id": 5, "source_type": "Repository", "enforcement": "active",
        })
        self.values["actions/policies/5"] = deepcopy(self.values["actions/policies/4"])
        self.values["actions/policies/5"]["rules"][0]["parameters"]["allowed_events"] = ["workflow_dispatch"]
        self.assertIn("policy 5 blocks required events", "\n".join(self.audit()))

    def test_native_queue_and_required_gate_must_be_configured(self):
        for kind, message in (("merge_queue", "native merge queue"),
                              ("required_status_checks", "Release queue validation")):
            with self.subTest(rule=kind):
                rules = self.lists["rules/branches/master"]
                self.lists["rules/branches/master"] = [
                    rule for rule in rules if rule["type"] != kind
                ]
                self.assertIn(message, "\n".join(self.audit()))
                self.lists["rules/branches/master"] = rules

    def test_native_queue_does_not_require_temporary_dispatch_tags(self):
        self.lists["rulesets?includes_parents=true"] = []
        self.lists["environments/release/deployment-branch-policies"] = [
            {"type": "branch", "name": "master"},
            {"type": "branch", "name": "branch-3.29.x"},
        ]
        self.assertEqual(self.audit(), [])

    def test_complete_settings_pass(self):
        self.assertEqual(self.audit(), [])

    def test_master_permission_does_not_cover_maintenance_or_tag(self):
        self.lists["environments/release/deployment-branch-policies"] = [
            {"type": "branch", "name": "master"}
        ]
        errors = self.audit()
        self.assertEqual(len(errors), 1)
        self.assertIn("branch-3.29.x", errors[0])

    def test_missing_admin_bypass_and_branch_protection_are_reported(self):
        self.values["rulesets/1"]["bypass_actors"] = []
        self.lists["rules/branches/branch-3.29.x"] = []
        errors = "\n".join(self.audit())
        self.assertIn("Grant all repository admins", errors)
        self.assertIn("Protect branch-3.29.x", errors)

    def test_tag_immutability_cannot_have_a_bypass(self):
        self.values["rulesets/3"]["bypass_actors"] = self.bypass
        self.assertIn("without bypass", "\n".join(self.audit()))

    def test_environment_approval_is_reported(self):
        self.values["environments/release"]["protection_rules"].append(
            {"type": "required_reviewers"}
        )
        self.assertIn("approval and wait", "\n".join(self.audit()))

    def test_bookkeeping_permission_must_cover_both_workflows(self):
        self.values["actions/policies/4"]["conditions"]["workflow_path"][
            "include"
        ] = [".github/workflows/label-release-notes.yml"]
        errors = self.audit()
        self.assertEqual(len(errors), 1)
        self.assertIn("call_jira_sync.yml", errors[0])

    def test_disabled_actions_policy_does_not_override_default_block(self):
        self.lists["actions/policies"][0]["enforcement"] = "disabled"
        self.assertEqual(len(self.audit()), 2)

    def test_broad_event_permissions_are_rejected(self):
        for includes in ([], ["~ALL"], [".github/workflows/*"]):
            with self.subTest(includes=includes):
                policy = self.values["actions/policies/4"]
                policy["conditions"]["workflow_path"]["include"] = includes
                self.assertIn(
                    "Scope pull_request_target", "\n".join(self.audit())
                )

    def test_all_environment_branches_require_protection(self):
        self.lists["environments/release/deployment-branch-policies"].append(
            {"type": "branch", "name": "branch-3.30.x"}
        )
        self.lists["rules/branches/branch-3.30.x"] = []
        self.assertIn("Protect branch-3.30.x", "\n".join(self.audit()))

    def test_wildcard_branch_and_unexpected_tag_access_are_rejected(self):
        self.lists["environments/release/deployment-branch-policies"].extend(
            [
                {"type": "branch", "name": "feature/*"},
                {"type": "tag", "name": "*"},
            ]
        )
        errors = "\n".join(self.audit())
        self.assertIn("wildcard release branch policy feature/*", errors)
        self.assertIn("unexpected release tag policy *", errors)

    def test_missing_environment_does_not_hide_other_prerequisites(self):
        self.values["environments/release"] = None
        self.values["rulesets/1"]["bypass_actors"] = []
        errors = "\n".join(self.audit())
        self.assertIn("Create the release environment", errors)
        self.assertIn("Configure GPG_PRIVATE_KEY", errors)
        self.assertIn("Grant all repository admins", errors)

    def test_excluded_bookkeeping_workflows_are_not_allowed(self):
        for exclusions, count in (
            ([".github/workflows/*"], 2),
            ([".github/workflows/call_jira_sync.yml"], 1),
        ):
            with self.subTest(exclusions=exclusions):
                policy = self.values["actions/policies/4"]
                policy["conditions"]["workflow_path"]["exclude"] = exclusions
                errors = self.audit()
                self.assertEqual(len(errors), count)
                self.assertTrue(
                    all(
                        "Allow required events" in error
                        for error in errors
                    )
                )
