"""Distribute pre-release interpreter/reactor pairs across released Scylla."""

import json
import os
import re


TARGETS = ('LTS', 'LTS-PRIOR', 'PRIOR', 'LATEST')
PYTHONS = ('3.11', '3.12', '3.13', '3.14', '3.15')
REACTORS = ('libev', 'asyncio', 'asyncore')


def release_version(raw):
    """Read get-version's JSON output and reject unresolved release targets."""
    value = json.loads(raw or '[]')
    if isinstance(value, list):
        value = value[0] if value else ''
    if not isinstance(value, str) or not re.fullmatch(
        r'[0-9]{4}\.[0-9]+\.[0-9]+', value,
    ):
        raise ValueError(f'Expected a released Scylla version, got {value!r}')
    return value


def integration_matrix(versions):
    """Keep every supported pair once, rotating through the release targets."""
    resolved = {target: release_version(versions[target]) for target in TARGETS}
    jobs = []
    # Reactor first ensures each release gets both libev and asyncio coverage.
    for reactor in REACTORS:
        for python in PYTHONS:
            if reactor == 'asyncore' and python != '3.11':
                continue
            target = TARGETS[len(jobs) % len(TARGETS)]
            jobs.append({
                'python-version': python,
                'event_loop_manager': reactor,
                'scylla-target': target,
                'scylla-version': 'release:' + resolved[target],
            })
    return {'include': jobs}


def main():
    versions = {target: os.environ[target.replace('-', '_')]
                for target in TARGETS}
    if versions['LTS-PRIOR'] in ('', '[]'):
        versions['LTS-PRIOR'] = os.environ.get('LTS_PRIOR_FALLBACK', '')
    matrix = integration_matrix(versions)
    outputs = {
        'matrix': json.dumps(matrix),
        'latest-version': release_version(versions['LATEST']),
    }
    with open(os.environ['GITHUB_OUTPUT'], 'a') as stream:
        for name, value in outputs.items():
            stream.write(f'{name}={value}\n')
    print(json.dumps(matrix, indent=2))
    if summary := os.environ.get('GITHUB_STEP_SUMMARY'):
        with open(summary, 'a') as stream:
            stream.write('| Python | Reactor | Scylla target | Version |\n')
            stream.write('| --- | --- | --- | --- |\n')
            for job in matrix['include']:
                stream.write('| {python-version} | {event_loop_manager} | '
                             '{scylla-target} | {scylla-version} |\n'.format(**job))


if __name__ == '__main__':
    main()
