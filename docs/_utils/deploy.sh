#!/bin/bash
set -euo pipefail

source_dir=${2:-./docs/_build/dirhtml}
remote="https://x-access-token:${GITHUB_TOKEN}@github.com/${GITHUB_REPOSITORY}.git"

if [ "$#" -gt 0 ]; then
    version=$1
    [[ "$version" =~ ^[0-9]+\.[0-9]+\.[0-9]+-scylla$ ]]
    test -f "$source_dir/$version/index.html"
    # Start from the deployed tree so other versions and shared files survive.
    git clone --depth 1 --single-branch --branch gh-pages "$remote" gh-pages
    rm -rf "gh-pages/$version"
    cp -r "$source_dir/$version" "gh-pages/$version"
    cd gh-pages
    git config --local user.email "action@scylladb.com"
    git config --local user.name "GitHub Action"
    git config --local commit.gpgsign false
    git add -- "$version"
    if git diff --cached --quiet; then exit 0; fi
    git commit -m "Publish docs for $version"
    # A concurrent update must fail instead of replacing its tree.
    git push origin HEAD:refs/heads/gh-pages
    exit 0
fi

test -f "$source_dir/index.html"
if git ls-remote --exit-code --heads "$remote" refs/heads/gh-pages >/dev/null; then
    git clone --depth 1 --single-branch --branch gh-pages "$remote" gh-pages
else
    status=$?
    # An absent branch is the only reason to initialize a new site.
    if [ "$status" -ne 2 ]; then exit "$status"; fi
    git init --initial-branch=gh-pages gh-pages
    git -C gh-pages remote add origin "$remote"
fi

# Retain unlisted version URLs while replacing shared files and rebuilt docs.
shopt -s dotglob nullglob
for path in gh-pages/*; do
    name=${path##*/}
    if [[ "$name" == .git ]]; then continue; fi
    if [[ -d "$path" && "$name" =~ ^[0-9]+\.[0-9]+\.[0-9]+(\.[0-9]+)?-scylla$ ]]; then
        continue
    fi
    rm -rf -- "$path"
done
for path in "$source_dir"/*; do
    name=${path##*/}
    [[ "$name" != .git ]]
    rm -rf -- "gh-pages/$name"
    cp -r -- "$path" "gh-pages/$name"
done

cd gh-pages
git config --local user.email "action@scylladb.com"
git config --local user.name "GitHub Action"
git config --local commit.gpgsign false
git add -A
if git diff --cached --quiet; then exit 0; fi
git commit -m "Publish docs"
git push origin HEAD:refs/heads/gh-pages
