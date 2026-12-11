"""Read production release prerequisites using a repository administrator token.

This command never writes GitHub settings, dispatches jobs or publishes artifacts.
Run it after configuring the release environment and before enabling releases.
"""

import argparse
from fnmatch import fnmatchcase
import re

import release


def concrete_branch(name):
    return bool(re.fullmatch(r"master|branch-\d+\.\d+\.x", name))


def publisher_actor(value):
    match = re.fullmatch(r"(Team|Integration):([1-9][0-9]*)", value)
    if not match:
        raise argparse.ArgumentTypeError("Use Team:ID or Integration:ID with a positive numeric ID.")
    return {
        "actor_type": match[1],
        "actor_id": int(match[2]),
        "bypass_mode": "always",
    }


def check(branches, publisher_actors=()):
    errors = []

    def expect(condition, message):
        if not condition:
            errors.append(message)

    environment = release.api("environments/release", missing_ok=True)
    expect(environment is not None, "Create the release environment.")
    environment = environment or {}
    expect(
        environment.get("deployment_branch_policy")
        == {
            "protected_branches": False,
            "custom_branch_policies": True,
        },
        "Keep custom deployment policies on the release environment.",
    )
    expect(
        not any(
            rule["type"] != "branch_policy"
            for rule in environment.get("protection_rules", [])
        ),
        "Remove approval and wait rules from the release environment.",
    )
    policies = (
        list(
            release.pages(
                "environments/release/deployment-branch-policies",
                "branch_policies",
            )
        )
        if environment
        else []
    )
    for branch in branches:
        expect(
            any(
                p["type"] == "branch" and p["name"] == branch for p in policies
            ),
            f"Allow branch {branch} in the release environment.",
        )

    allowed_branches = set(branches)
    for policy in policies:
        if policy["type"] == "branch":
            name = policy["name"]
            concrete = concrete_branch(name)
            expect(
                concrete,
                f"Remove untrusted or wildcard release branch policy {name}.",
            )
            if concrete:
                allowed_branches.add(name)
        else:
            expect(
                policy["type"] == "tag"
                and policy["name"] == "release-publish-*",
                f"Remove unexpected release tag policy {policy['name']}.",
            )

    secrets = (
        {
            s["name"]
            for s in release.pages("environments/release/secrets", "secrets")
        }
        if environment
        else set()
    )
    for name in ("GPG_PRIVATE_KEY", "GPG_PASSPHRASE", "PUBLISHER_TOKEN"):
        expect(
            name in secrets, f"Configure {name} in the release environment."
        )
    expect(
        (release.api("immutable-releases", missing_ok=True) or {}).get("enabled") is True,
        "Enable immutable GitHub releases.",
    )

    for branch in sorted(allowed_branches):
        rules = list(
            release.pages("rules/branches/" + release.quote(branch, safe=""))
        )
        pr_rules = [rule for rule in rules if rule["type"] == "pull_request"]
        expect(pr_rules, f"Protect {branch} with a pull request requirement.")
        queue_rules = [rule for rule in rules if rule["type"] == "merge_queue"]
        expect(queue_rules, f"Enable the native merge queue on {branch}.")
        for rule in queue_rules:
            parameters = rule["parameters"]
            expect(parameters.get("max_entries_to_build") == 1
                   and parameters.get("max_entries_to_merge") == 1,
                   f"Validate and merge one queue entry at a time on {branch}.")
            expect(parameters.get("check_response_timeout_minutes", 0) >= 240,
                   f"Allow at least 240 minutes for queue checks on {branch}.")
        expect(any(
            rule["type"] == "required_status_checks" and any(
                check["context"] == "Release queue validation"
                and check.get("integration_id") == 15368
                for check in rule["parameters"]["required_status_checks"]
            ) for rule in rules
        ), f"Require Release queue validation on {branch}.")
        for rule in pr_rules:
            ruleset = release.api(f"rulesets/{rule['ruleset_id']}")
            expect(
                release.ADMIN_BYPASS in ruleset["bypass_actors"],
                f"Grant all repository admins an Always bypass on {branch}.",
            )

    tag_rulesets = []
    for summary in release.pages("rulesets?includes_parents=true"):
        if summary["target"] != "tag" or summary["enforcement"] != "active":
            continue
        ruleset = release.api(f"rulesets/{summary['id']}")
        refs = ruleset["conditions"]["ref_name"]
        # This literal policy covers every temporary publication ref.
        if (
            "refs/tags/release-publish-*" in refs["include"]
            and not refs["exclude"]
        ):
            tag_rulesets.append(ruleset)
    creation_rulesets = [
        ruleset for ruleset in tag_rulesets
        if any(rule["type"] == "creation" for rule in ruleset["rules"])
    ]
    expect(
        all(
            release.ADMIN_BYPASS in ruleset["bypass_actors"]
            and all(
                actor == release.ADMIN_BYPASS
                or actor == {
                    "actor_type": "OrganizationAdmin",
                    "actor_id": None,
                    "bypass_mode": "always",
                }
                or actor in publisher_actors
                for actor in ruleset["bypass_actors"]
            )
            for ruleset in creation_rulesets
        ),
        "Restrict release-publish-* tag creation to administrators and explicitly configured publishers in every matching ruleset.",
    )
    legacy_refs = release.api("git/matching-refs/tags/release-publish-")
    expect(
        not legacy_refs and not tag_rulesets or any(
            {"update", "deletion"}
            <= {rule["type"] for rule in ruleset["rules"]}
            and not ruleset["bypass_actors"]
            for ruleset in tag_rulesets
        ),
        "Protect release-publish-* tags against updates and deletions without bypass.",
    )

    bookkeeping = {
        ".github/workflows/label-release-notes.yml": {
            "merge_group", "workflow_call", "workflow_dispatch",
        },
        ".github/workflows/call_jira_sync.yml": {"pull_request_target"},
    }
    allowed = set()
    for summary in release.pages("actions/policies", "policies"):
        if summary["enforcement"] != "active":
            continue
        try:
            if summary["source_type"] == "Repository":
                policy = release.api(f"actions/policies/{summary['id']}")
            else:
                policy = release.gh(summary["_links"]["self"]["href"])
        except (release.Invalid, KeyError):
            errors.append(f"Cannot inspect inherited Actions policy {summary['id']}.")
            continue
        scope = policy.get("conditions", {}).get("workflow_path", {})
        includes = scope.get("include", [])
        excludes = scope.get("exclude", [])
        rules = [rule for rule in policy["rules"]
                 if rule["type"] == "restrict_action_events"]
        if not rules:
            continue
        for rule in rules:
            events = set(rule["parameters"]["allowed_events"])
            narrow = bool(includes) and set(includes) <= bookkeeping.keys()
            if "pull_request_target" in events:
                expect(narrow, "Scope pull_request_target policies to the two bookkeeping workflows.")
            for path, required in bookkeeping.items():
                matches = not includes or any(
                    pattern == "~ALL" or fnmatchcase(path, pattern)
                    for pattern in includes
                )
                if not matches or any(fnmatchcase(path, pattern) for pattern in excludes):
                    continue
                expect(required <= events,
                       f"Actions policy {summary['id']} blocks required events for {path}.")
                if narrow and required <= events:
                    allowed.add(path)
    for path in sorted(bookkeeping):
        expect(path in allowed,
               f"Allow required events for {path} in Actions policies: "
               + ", ".join(sorted(bookkeeping[path])) + ".")
    return errors


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--branch",
        action="append",
        required=True,
        help="Maintained release branch; repeat for each branch",
    )
    parser.add_argument(
        "--publisher-actor",
        action="append",
        type=publisher_actor,
        default=[],
        help="Additional trusted creation bypass, Team:ID or Integration:ID; repeat as needed",
    )
    args = parser.parse_args()
    if any(
        not concrete_branch(branch)
        for branch in args.branch
    ):
        parser.error("Use master or branch-MAJOR.MINOR.x.")
    errors = check(args.branch, args.publisher_actor)
    for error in errors:
        print(error)
    if errors:
        raise SystemExit(1)
    print("Release repository settings passed; no publication was performed.")


if __name__ == "__main__":
    main()
