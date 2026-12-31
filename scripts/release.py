"""Computes the versions of the lab. The git tags are their only source.

  release.py next [--bump major|minor|patch]  prints the tag of the next candidate
  release.py describe TAG                     prints the title and the start of the notes
  release.py promote [TAG]                    prints the same for the final version of a candidate,
                                              by default the latest one

`task release:rc` uses the first one. The others are for release.yml and promote.yml, so they print
the lines of $GITHUB_OUTPUT. It only needs Python and git.
"""

import argparse
import os
import re
import subprocess
import sys

FIRST_VERSION = (1, 0, 0)
# The last tag before the lab had versions of its own. The notes of the first version start there.
TAG_BEFORE_FIRST_VERSION = "spark3.5.7"

LEVELS = ["patch", "minor", "major"]
NUMBER = "(0|[1-9][0-9]*)"
TAG = re.compile(rf"v{NUMBER}\.{NUMBER}\.{NUMBER}(?:-rc\.{NUMBER})?")
COMMIT = re.compile(r"(\w+)(?:\([^)]*\))?(!)?:\s*\S")


def parse_tag(tag):
    """Returns the version and the number of the candidate, which is None for a final version."""
    match = TAG.fullmatch(tag)
    if not match:
        return None
    major, minor, patch, candidate = match.groups()
    return (int(major), int(minor), int(patch)), None if candidate is None else int(candidate)


def format_tag(version, candidate=None):
    tag = "v{}.{}.{}".format(*version)
    return tag if candidate is None else f"{tag}-rc.{candidate}"


def parse_candidate(tag):
    parsed = parse_tag(tag)
    if not parsed or parsed[1] is None:
        sys.exit(f"'{tag}' is not a candidate, such as v1.0.0-rc.1.")
    return parsed


def split_tags(tags):
    """Returns the final versions, and the candidates as (version, number). Ignores other tags."""
    parsed = [parsed for tag in tags if (parsed := parse_tag(tag))]
    finals = [version for version, candidate in parsed if candidate is None]
    candidates = [(version, candidate) for version, candidate in parsed if candidate is not None]
    return finals, candidates


def commit_level(subject):
    match = COMMIT.match(subject)
    if match and match[2]:
        return "major"
    if match and match[1].lower() == "feat":
        return "minor"
    return "patch"


def raise_version(version, level):
    major, minor, patch = version
    if level == "major":
        return major + 1, 0, 0
    if level == "minor":
        return major, minor + 1, 0
    return major, minor, patch + 1


def next_candidate(tags, commits=(), dependencies_changed=False, bump=None):
    """Computes the tag of the next candidate from what changed since the last final version."""
    finals, candidates = split_tags(tags)
    last = max(finals, default=None)
    if last is None:
        target = FIRST_VERSION
        pending = [version for version, _ in candidates]
    else:
        levels = [commit_level(subject) for subject in commits]
        levels += ["minor" if dependencies_changed else "patch", bump or "patch"]
        target = raise_version(last, max(levels, key=LEVELS.index))
        pending = [version for version, _ in candidates if version > last]
    # Never below a candidate that was not promoted, or the one after BUMP=major would go back.
    target = max([target, *pending])
    number = max((number for version, number in candidates if version == target), default=0) + 1
    return format_tag(target, number)


def previous_tag(tags, version):
    """The notes start here. By itself, GitHub would start them at the last candidate."""
    finals, _ = split_tags(tags)
    previous = max((final for final in finals if final < version), default=None)
    return format_tag(previous) if previous else TAG_BEFORE_FIRST_VERSION


def choose_candidate(tags, tag=None):
    """Returns the candidate to promote, by default the latest one, and its final version."""
    finals, candidates = split_tags(tags)
    if not tag:
        if not candidates:
            sys.exit("There is no candidate. Create one with 'task release:rc'.")
        tag = format_tag(*max(candidates))
    version, _ = parse_candidate(tag)
    if tag not in tags:
        sys.exit(f"The tag {tag} does not exist.")
    if version in finals:
        sys.exit(f"{format_tag(version)} was already released, so {tag} cannot be promoted.")
    return tag, format_tag(version)


def dependencies(files):
    """Returns the versions of Spark and Delta Lake, from the text of the files that have them."""
    spark = re.search(r"^ARG SPARK_VERSION=(\S+)", files, re.MULTILINE)
    # Up to v1.0.0-rc.2, the one of Delta Lake was in the Dockerfile too.
    delta = re.search(r"<delta\.version>(.+)</|^ARG DELTA_VERSION=(\S+)", files, re.MULTILINE)
    if not spark or not delta:
        sys.exit("The files in docker/ do not have the versions of Spark and Delta Lake.")
    return spark[1], delta[1] or delta[2]


def git(*args):
    command = ["git", *args]
    return subprocess.run(command, check=True, stdout=subprocess.PIPE, text=True).stdout  # noqa: S603


def dependencies_at(ref):
    files = git("ls-tree", "--name-only", ref, "docker/Dockerfile", "docker/pom.xml").split()
    return dependencies("\n".join(git("show", f"{ref}:{file}") for file in files))


def describe(tags, candidate, tag):
    """Returns the title of `tag`, with the files of the candidate, and where its notes start."""
    title = "{} (Spark {}, Delta Lake {})".format(tag, *dependencies_at(candidate))
    return {"title": title, "previous": previous_tag(tags, parse_tag(tag)[0])}


def main():
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("next").add_argument("--bump", choices=LEVELS)
    commands.add_parser("describe").add_argument("tag")
    commands.add_parser("promote").add_argument("tag", nargs="?")
    args = parser.parse_args()

    tags = git("tag", "--list", "v*").split()
    if args.command == "next":
        finals, _ = split_tags(tags)
        commits, changed = [], False
        if finals:
            last = format_tag(max(finals))
            commits = git("log", "--format=%s", f"{last}..HEAD").splitlines()
            changed = dependencies_at(last) != dependencies_at("HEAD")
        print(next_candidate(tags, commits, changed, args.bump))
        return

    if args.command == "describe":
        parse_candidate(args.tag)
        outputs = describe(tags, args.tag, args.tag)
    else:
        candidate, final = choose_candidate(tags, args.tag)
        outputs = {"candidate": candidate, "final": final, **describe(tags, candidate, final)}
    for name, value in outputs.items():
        print(f"{name}={value}")


if __name__ == "__main__":
    try:
        main()
    except SystemExit as error:
        # In a workflow, show the message with the results. `gh run watch` prints it too.
        if isinstance(error.code, str) and os.environ.get("GITHUB_ACTIONS"):
            # Not in stdout, which the workflows write to $GITHUB_OUTPUT.
            sys.exit(f"::error::{error.code}")
        raise
