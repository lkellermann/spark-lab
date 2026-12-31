"""Tests of scripts/release.py. The ones that need git create a small repository."""

import subprocess
import sys

import pytest
import release

# The tags that the repository had before v1.0.0.
OLD_TAGS = ["spark-apps-archive", "spark3.5.3", "spark3.5.7"]


@pytest.mark.parametrize(
    ("tag", "parsed"),
    [
        ("v1.2.3", ((1, 2, 3), None)),
        ("v1.2.3-rc.4", ((1, 2, 3), 4)),
        ("1.2.3", None),
        ("v1.2", None),
        ("v1.2.3-rc", None),
        ("v1.2.3-beta.1", None),
        ("v01.2.3", None),
        ("v1.2.3-rc.1\n", None),
        ("spark3.5.7", None),
    ],
)
def test_parse_tag(tag, parsed):
    assert release.parse_tag(tag) == parsed


@pytest.mark.parametrize(
    ("subject", "level"),
    [
        ("feat!: remove an experiment.", "major"),
        ("fix(lab)!: rename the tasks.", "major"),
        ("feat: add an experiment.", "minor"),
        ("feat(lab): add an experiment.", "minor"),
        ("fix: correct a link.", "patch"),
        ("docs: explain feat: and what it does!", "patch"),
        ("feature: not a type of conventional commits.", "patch"),
        ("Merge pull request #13 from someone/feat/branch", "patch"),
        ("", "patch"),
    ],
)
def test_commit_level(subject, level):
    assert release.commit_level(subject) == level


class TestNextCandidate:
    @pytest.mark.parametrize("bump", [None, *release.LEVELS])
    def test_starts_at_the_first_version(self, bump):
        commits = ["feat!: change everything."]
        assert release.next_candidate(OLD_TAGS, commits, True, bump) == "v1.0.0-rc.1"

    def test_counts_the_candidates_of_the_first_version(self):
        tags = [*OLD_TAGS, "v1.0.0-rc.1", "v1.0.0-rc.2"]
        assert release.next_candidate(tags) == "v1.0.0-rc.3"

    @pytest.mark.parametrize(
        ("commits", "expected"),
        [
            ([], "v1.2.4-rc.1"),
            (["docs: fix a typo."], "v1.2.4-rc.1"),
            (["fix: a.", "feat: b.", "docs: c."], "v1.3.0-rc.1"),
            (["feat: a.", "fix!: b."], "v2.0.0-rc.1"),
        ],
    )
    def test_highest_commit_wins(self, commits, expected):
        assert release.next_candidate(["v1.2.3"], commits) == expected

    def test_new_dependencies_are_a_minor_version(self):
        assert release.next_candidate(["v1.2.3"], ["build: upgrade."], True) == "v1.3.0-rc.1"
        assert release.next_candidate(["v1.2.3"], ["build!: upgrade."], True) == "v2.0.0-rc.1"

    @pytest.mark.parametrize(
        ("bump", "expected"),
        [("patch", "v1.3.0-rc.1"), ("minor", "v1.3.0-rc.1"), ("major", "v2.0.0-rc.1")],
    )
    def test_bump_only_raises(self, bump, expected):
        assert release.next_candidate(["v1.2.3"], ["feat: a."], bump=bump) == expected

    def test_starts_from_the_highest_final_version(self):
        assert release.next_candidate(["v1.10.0", "v1.9.0", "v1.2.0"]) == "v1.10.1-rc.1"

    def test_continues_a_candidate_that_was_not_promoted(self):
        # BUMP=major made v2.0.0-rc.1. The next one does not need it again.
        tags = ["v1.2.3", "v2.0.0-rc.1"]
        assert release.next_candidate(tags, ["fix: a."]) == "v2.0.0-rc.2"

    def test_leaves_a_lower_candidate_that_was_not_promoted(self):
        tags = ["v1.2.3", "v1.2.4-rc.1", "v1.2.4-rc.2"]
        assert release.next_candidate(tags, ["fix: a.", "feat: b."]) == "v1.3.0-rc.1"

    def test_ignores_the_candidates_of_released_versions(self):
        tags = ["v1.2.3-rc.1", "v1.2.3", "v1.1.0-rc.7"]
        assert release.next_candidate(tags, ["fix: a."]) == "v1.2.4-rc.1"

    def test_never_repeats_a_number(self):
        # Even if v1.2.4-rc.1 was deleted, and with 10 after 9.
        tags = ["v1.2.3", "v1.2.4-rc.9", "v1.2.4-rc.10"]
        assert release.next_candidate(tags) == "v1.2.4-rc.11"


class TestChooseCandidate:
    TAGS = ["v1.0.0-rc.1", "v1.0.0", "v1.1.0-rc.9", "v1.1.0-rc.10", "v1.0.1-rc.1"]

    def test_latest_by_default(self):
        assert release.choose_candidate(self.TAGS) == ("v1.1.0-rc.10", "v1.1.0")
        # What the workflow sends when the field is empty.
        assert release.choose_candidate(self.TAGS, "") == ("v1.1.0-rc.10", "v1.1.0")

    def test_the_one_that_was_asked_for(self):
        assert release.choose_candidate(self.TAGS, "v1.1.0-rc.9") == ("v1.1.0-rc.9", "v1.1.0")

    @pytest.mark.parametrize(
        ("tags", "tag", "message"),
        [
            (OLD_TAGS, None, "no candidate"),
            (TAGS, "v1.1.0", "not a candidate"),
            (TAGS, "1.1.0-rc.9", "not a candidate"),
            (TAGS, "v1.1.0-rc.11", "does not exist"),
            (TAGS, "v1.0.0-rc.1", "already released"),
            (["v1.0.0-rc.1", "v1.0.0"], None, "already released"),
        ],
    )
    def test_refuses(self, tags, tag, message):
        with pytest.raises(SystemExit, match=message):
            release.choose_candidate(tags, tag)


def test_previous_tag():
    tags = [*OLD_TAGS, "v1.0.0", "v1.1.0-rc.1", "v1.1.0", "v1.2.0-rc.1"]
    assert release.previous_tag(OLD_TAGS, (1, 0, 0)) == "spark3.5.7"
    assert release.previous_tag(tags, (1, 0, 0)) == "spark3.5.7"
    assert release.previous_tag(tags, (1, 1, 0)) == "v1.0.0"
    assert release.previous_tag(tags, (1, 2, 0)) == "v1.1.0"


def test_reads_the_files_of_this_repository(request):
    docker = request.config.rootpath / "docker"
    files = (docker / "Dockerfile").read_text() + (docker / "pom.xml").read_text()
    assert all(version[0].isdigit() for version in release.dependencies(files))


def test_reads_the_candidates_from_before_the_pom():
    dockerfile = "ARG SPARK_VERSION=4.3.0\nARG SCALA_VERSION=2.13\nARG DELTA_VERSION=4.5.0\n"
    assert release.dependencies(dockerfile) == ("4.3.0", "4.5.0")


def test_refuses_files_without_versions():
    with pytest.raises(SystemExit, match="do not have the versions"):
        release.dependencies("ARG SPARK_VERSION=4.3.0\nFROM scratch\n")


class Repository:
    def __init__(self, path):
        self.path = path
        (path / "docker").mkdir()
        self.git("init", "--quiet")

    def git(self, *args):
        subprocess.run(["git", *args], cwd=self.path, check=True)

    def commit(self, subject, spark="4.3.0", delta="4.5.0"):
        (self.path / "docker/Dockerfile").write_text(f"ARG SPARK_VERSION={spark}\n")
        (self.path / "docker/pom.xml").write_text(f"<delta.version>{delta}</delta.version>\n")
        self.git("add", ".")
        self.git("commit", "--quiet", "--allow-empty", "--message", subject)

    def run(self, *args):
        command = [sys.executable, release.__file__, *args]
        return subprocess.run(command, cwd=self.path, capture_output=True, text=True, check=False)

    def output(self, *args):
        result = self.run(*args)
        assert result.returncode == 0, result.stderr
        return result.stdout.splitlines()


@pytest.fixture
def repository(tmp_path, monkeypatch):
    # Not the settings of this machine, such as signing each commit.
    monkeypatch.setenv("GIT_CONFIG_GLOBAL", "/dev/null")
    monkeypatch.setenv("GIT_CONFIG_NOSYSTEM", "1")
    # A git hook sets these, and they would point to this repository.
    monkeypatch.delenv("GIT_DIR", raising=False)
    monkeypatch.delenv("GIT_INDEX_FILE", raising=False)
    monkeypatch.delenv("GITHUB_ACTIONS", raising=False)
    for role in ("AUTHOR", "COMMITTER"):
        monkeypatch.setenv(f"GIT_{role}_NAME", "Test")
        monkeypatch.setenv(f"GIT_{role}_EMAIL", "test@example.com")
    return Repository(tmp_path)


def test_versions_of_a_repository(repository):
    repository.commit("feat!: start.")
    assert repository.output("next") == ["v1.0.0-rc.1"]
    repository.git("tag", "--annotate", "v1.0.0-rc.1", "--message", "v1.0.0-rc.1")
    assert repository.output("promote") == [
        "candidate=v1.0.0-rc.1",
        "final=v1.0.0",
        "title=v1.0.0 (Spark 4.3.0, Delta Lake 4.5.0)",
        "previous=spark3.5.7",
    ]
    repository.git("tag", "v1.0.0")

    # Only the commits after v1.0.0 count.
    repository.commit("fix: a.")
    assert repository.output("next") == ["v1.0.1-rc.1"]
    assert repository.output("next", "--bump", "minor") == ["v1.1.0-rc.1"]

    repository.commit("build: upgrade Delta Lake.", delta="4.6.0")
    assert repository.output("next") == ["v1.1.0-rc.1"]
    repository.git("tag", "v1.1.0-rc.1")

    # The title has the versions of the candidate, not of the last commit.
    repository.commit("build: upgrade Spark.", spark="4.4.0", delta="4.6.0")
    title = "(Spark 4.3.0, Delta Lake 4.6.0)"
    assert repository.output("describe", "v1.1.0-rc.1") == [
        f"title=v1.1.0-rc.1 {title}",
        "previous=v1.0.0",
    ]
    assert f"title=v1.1.0 {title}" in repository.output("promote", "")
    assert repository.output("next") == ["v1.1.0-rc.2"]


def test_errors(repository, monkeypatch):
    repository.commit("feat: start.")
    assert repository.run("next", "--bump", "huge").returncode != 0

    result = repository.run("promote", "v1.0.0-rc.1")
    assert (result.returncode, result.stdout) == (1, "")
    assert "The tag v1.0.0-rc.1 does not exist." in result.stderr

    monkeypatch.setenv("GITHUB_ACTIONS", "true")
    result = repository.run("describe", "v1.0.0")
    assert (result.returncode, result.stdout) == (1, "")
    assert result.stderr.startswith("::error::'v1.0.0' is not a candidate")
