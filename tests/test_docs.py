"""The documentation has to keep up with the code."""

import re
import runpy
from pathlib import Path

import pytest
import yaml
from pydantic import BaseModel

from backup_guard import __version__
from backup_guard.cli import main
from backup_guard.config import Config, expand_env

ROOT = Path(__file__).parent.parent
REPOSITORY = (
    r"https://(?:github\.com/adnannazir/backup-guard/(?:blob|tree)"
    r"|raw\.githubusercontent\.com/adnannazir/backup-guard)/main/"
)
DOCS = [*ROOT.glob("*.md"), *ROOT.glob("docs/*.md"), *ROOT.glob("examples/**/*.md")]


def keys(model: type[BaseModel]):
    for name, field in model.model_fields.items():
        yield name
        for part in [field.annotation, *getattr(field.annotation, "__args__", [])]:
            for inner in [part, *getattr(part, "__args__", [])]:
                if isinstance(inner, type) and issubclass(inner, BaseModel):
                    yield from keys(inner)


def test_every_option_is_documented():
    text = (ROOT / "docs" / "configuration.md").read_text()
    missing = {k for k in keys(Config) if f"`{k}`" not in text} - {"name", "sql", "database"}
    assert not missing


def test_every_command_is_in_the_readme():
    text = (ROOT / "README.md").read_text()
    assert not [name for name in main.commands if f"backup-guard {name}" not in text]


@pytest.mark.parametrize("path", DOCS, ids=lambda p: str(p.relative_to(ROOT)))
def test_links_lead_somewhere(path):
    # The README is also the page on PyPI, where only whole addresses work.
    text = (
        re.sub(REPOSITORY, "", path.read_text()) if path.name == "README.md" else path.read_text()
    )
    for target in re.findall(r"\]\((?!https?:)([^)]+)\)", text):
        file, _, anchor = target.partition("#")
        linked = (path.parent / file).resolve() if file else path
        assert linked.exists(), target
        if anchor:
            titles = re.findall(r"^#+ (.+)$", linked.read_text(), re.M)
            slugs = {re.sub(r"[^\w\- ]", "", t.lower()).replace(" ", "-") for t in titles}
            assert anchor in slugs, target


def test_the_readme_has_whole_addresses():
    assert not re.findall(r"\]\((?!https?:|#)([^)]+)\)", (ROOT / "README.md").read_text())


def configs():
    for path in ROOT.glob("demo/backup-guard*.yml"):
        yield path.name, path.read_text()
    for path in DOCS:
        for number, block in enumerate(re.findall(r"```yaml\n(.*?)```", path.read_text(), re.S)):
            if "backup:" in block:
                yield f"{path.name}-{number}", block
    for doc in yaml.safe_load_all((ROOT / "examples/kubernetes-cronjob.yml").read_text()):
        if doc["kind"] == "ConfigMap":
            yield "kubernetes", doc["data"]["backup-guard.yml"]


@pytest.mark.parametrize(("name", "text"), list(configs()))
def test_example_configs_are_valid(name, text):
    Config.model_validate(expand_env(yaml.safe_load(text)))


def test_every_image_is_released_and_documented():
    bake = (ROOT / "docker-bake.hcl").read_text()
    matrix = re.findall(r'target "(\w+)".*?version = \[(.*?)\]', bake, re.S)
    images = [f"{name}-{v}" for name, versions in matrix for v in re.findall(r'"(.+?)"', versions)]
    assert len(images) > 10
    release = yaml.safe_load((ROOT / ".github/workflows/release.yml").read_text())
    built = release["jobs"]["images"]["strategy"]["matrix"]["target"]
    assert built == [image.replace(".", "-") for image in images]
    readme = (ROOT / "README.md").read_text()
    ends = [i for i in images if i.startswith("postgres")]
    named = [i for i in images if not i.startswith("postgres")] + [ends[0], ends[-1]]
    assert not [image for image in named if f"`{image}`" not in readme]


def test_the_version_has_notes():
    assert f"\n## {__version__}\n" in (ROOT / "CHANGELOG.md").read_text()


def test_the_package_comes_from_the_release():
    """Nobody should be sent to PyPI, where the name does not belong to this project."""
    package = (
        "https://github.com/adnannazir/backup-guard/releases/download/"
        f"v{__version__}/backup_guard-{__version__}-py3-none-any.whl"
    )
    for path in [*DOCS, *ROOT.glob("src/**/*.py")]:
        text = path.read_text()
        commands = re.findall(r"pip(?:x|3)? install .*backup-guard.*", text)
        assert not [c for c in commands if f"backup-guard[all] @ {package}" not in c], path.name
        assert text.count("/releases/download/") == text.count(package), path.name
    assert package in (ROOT / "README.md").read_text()


def test_release_notes():
    notes = runpy.run_path(str(ROOT / ".github/release-notes.py"))["notes"]
    log = (
        "# Changelog\n\n## 0.2.0\n\nTwo\nlines, [a](docs/a.md#b).\n\n- One\n  point.\n"
        "- [Two](https://x.y)\n\n### Fixed\n\n- `x`\n\n\n## 0.1.0\n\nOld\n"
    )
    assert notes(log, "0.2.0") == (
        "Two lines, [a](https://github.com/adnannazir/backup-guard/blob/v0.2.0/docs/a.md#b).\n\n"
        "- One point.\n- [Two](https://x.y)\n\n### Fixed\n\n- `x`\n"
    )
    assert notes(log, "0.1.0") == "Old\n"
    current = notes((ROOT / "CHANGELOG.md").read_text(), __version__)
    assert "\n## " not in current and not re.search(r"\]\((?!https:)", current)
