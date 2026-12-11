#!/usr/bin/env python3
"""Print the locked dependency closure of one workspace package.

Usage: cargo-lock-closure.py CARGO_LOCK PACKAGE

Prints one "name version" line per package that PACKAGE depends on,
transitively, according to the lockfile (every target and feature the lock
records). A dependency bump that only affects other workspace members
leaves the output unchanged. The lock records each package's dependencies
with features unified across the workspace, so the closure can include a
few crates PACKAGE does not compile (for example a TLS backend only another
member enables): comparing closures may report a change that does not
affect PACKAGE's build, never the reverse.

Standard library only, so it runs on the deploy runner without installs.
"""

import re
import sys


def parse(text):
    packages = []
    for block in re.split(r"^\[\[package\]\]$", text, flags=re.M)[1:]:
        name = re.search(r'^name = "([^"]+)"$', block, re.M).group(1)
        version = re.search(r'^version = "([^"]+)"$', block, re.M).group(1)
        deps = []
        match = re.search(r"^dependencies = \[\n(.*?)^\]$", block, re.M | re.S)
        if match:
            deps = re.findall(r'^\s*"([^"]+)",?$', match.group(1), re.M)
        packages.append((name, version, deps))
    return packages


def closure(packages, root):
    by_name = {}
    for name, version, deps in packages:
        by_name.setdefault(name, {})[version] = deps

    def resolve(entry):
        # Lock entries are "name", or "name version [(source)]" when the lock
        # holds more than one version of that name.
        parts = entry.split(" ")
        versions = by_name[parts[0]]
        if len(parts) == 1:
            (version,) = versions
            return parts[0], version
        return parts[0], parts[1]

    roots = by_name.get(root)
    if not roots:
        sys.exit(f"{root} not found in lockfile")
    (root_version,) = roots
    seen, stack = set(), [(root, root_version)]
    while stack:
        name, version = stack.pop()
        for entry in by_name[name][version]:
            dep = resolve(entry)
            if dep not in seen:
                seen.add(dep)
                stack.append(dep)
    return sorted(seen)


def main():
    lock, root = sys.argv[1], sys.argv[2]
    with open(lock, encoding="utf-8") as handle:
        packages = parse(handle.read())
    for name, version in closure(packages, root):
        print(name, version)


if __name__ == "__main__":
    main()
