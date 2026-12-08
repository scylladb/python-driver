"""Read production release prerequisites using a repository administrator token.

This command never writes GitHub settings, dispatches jobs or publishes artifacts.
Run it after configuring the release environment and before enabling releases.
"""

import argparse
from fnmatch import fnmatchcase
import re

import release


def check(branches):
    errors = []

    def expect(condition, message):
        if not condition:
            errors.append(message)

    environment = release.api('environments/release')
    expect(environment['deployment_branch_policy'] == {
        'protected_branches': False, 'custom_branch_policies': True,
    }, 'Keep custom deployment policies on the release environment.')
    expect(not any(rule['type'] != 'branch_policy'
                   for rule in environment['protection_rules']),
           'Remove approval and wait rules from the release environment.')
    policies = list(release.pages(
        'environments/release/deployment-branch-policies', 'branch_policies'))
    for branch in branches:
        expect(any(p['type'] == 'branch' and p['name'] == branch for p in policies),
               f'Allow branch {branch} in the release environment.')
    expect(any(p['type'] == 'tag' and p['name'] == 'release-publish-*'
               for p in policies),
           'Allow tag policy release-publish-* in the release environment.')

    secrets = {s['name'] for s in release.pages('environments/release/secrets', 'secrets')}
    for name in ('GPG_PRIVATE_KEY', 'GPG_PASSPHRASE', 'PUBLISHER_TOKEN'):
        expect(name in secrets, f'Configure {name} in the release environment.')
    expect(release.api('immutable-releases')['enabled'],
           'Enable immutable GitHub releases.')

    team = release.gh('orgs/scylladb/teams/python-driver-publisher', missing_ok=True)
    expect(team is not None, 'Create the dedicated python-driver-publisher team.')
    if team:
        members = release.gh('orgs/scylladb/teams/python-driver-publisher/members?per_page=100')
        expect([member['login'] for member in members] == ['scylladb-publisher'],
               'Keep only scylladb-publisher in the publisher team.')
    bypass = ([{'actor_id': team['id'], 'actor_type': 'Team', 'bypass_mode': 'always'}]
              if team else [])
    for branch in branches:
        rules = list(release.pages('rules/branches/' + release.quote(branch, safe='')))
        pr_rules = [rule for rule in rules if rule['type'] == 'pull_request']
        expect(pr_rules, f'Protect {branch} with a pull request requirement.')
        for rule in pr_rules:
            ruleset = release.api(f"rulesets/{rule['ruleset_id']}")
            expect(team and bypass[0] in ruleset['bypass_actors'],
                   f'Grant the publisher team an Always bypass on {branch}.')

    tag_rulesets = []
    for summary in release.pages('rulesets?includes_parents=true'):
        if summary['target'] != 'tag' or summary['enforcement'] != 'active':
            continue
        ruleset = release.api(f"rulesets/{summary['id']}")
        refs = ruleset['conditions']['ref_name']
        # This literal policy covers every temporary publication ref.
        if 'refs/tags/release-publish-*' in refs['include'] and not refs['exclude']:
            tag_rulesets.append(ruleset)
    expect(any(any(rule['type'] == 'creation' for rule in ruleset['rules'])
               and team and ruleset['bypass_actors'] == bypass
               for ruleset in tag_rulesets),
           'Restrict release-publish-* tag creation to the publisher team.')
    expect(any({'update', 'deletion'} <= {rule['type'] for rule in ruleset['rules']}
               and not ruleset['bypass_actors'] for ruleset in tag_rulesets),
           'Protect release-publish-* tags against updates and deletions without bypass.')

    actions = list(release.pages('actions/policies', 'policies'))
    for path in ('.github/workflows/label-release-notes.yml',
                 '.github/workflows/call_jira_sync.yml'):
        allowed = False
        for summary in actions:
            if summary['source_type'] != 'Repository' or summary['enforcement'] != 'active':
                continue
            policy = release.api(f"actions/policies/{summary['id']}")
            scope = policy.get('conditions', {}).get('workflow_path', {})
            includes = scope.get('include', [])
            if (includes and '~ALL' not in includes
                    and not any(fnmatchcase(path, pattern) for pattern in includes)):
                continue
            if any(fnmatchcase(path, pattern) for pattern in scope.get('exclude', [])):
                continue
            allowed |= any(rule['type'] == 'restrict_action_events'
                           and 'pull_request_target' in rule['parameters']['allowed_events']
                           for rule in policy['rules'])
        expect(allowed, f'Allow pull_request_target explicitly for {path} in Actions policies.')
    return errors


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--branch', action='append', required=True,
                        help='Maintained release branch; repeat for each branch')
    args = parser.parse_args()
    if any(re.fullmatch(r'master|branch-.+', branch) is None for branch in args.branch):
        parser.error('Use master or a branch-* maintenance branch.')
    errors = check(args.branch)
    for error in errors:
        print(error)
    if errors:
        raise SystemExit(1)
    print('Release repository settings passed; no publication was performed.')


if __name__ == '__main__':
    main()
