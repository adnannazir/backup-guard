"""Prints the section of one version in CHANGELOG.md, as the text of its release on GitHub."""

import re
import sys
from pathlib import Path

REPOSITORY = "https://github.com/adnannazir/backup-guard"


def notes(changelog: str, version: str) -> str:
    text = re.split(r"^## ", changelog, flags=re.M)
    (section,) = [part for part in text if part.split("\n", 1)[0] == version]
    section = section.split("\n", 1)[1].strip()
    # A release shows every line break, and has no files next to it that a link could lead to.
    section = re.sub(r"(?<=\S)\n *(?=[^\s#-])", " ", section)
    return re.sub(r"\]\((?!https?:|#)", f"]({REPOSITORY}/blob/v{version}/", section) + "\n"


if __name__ == "__main__":
    print(notes(Path("CHANGELOG.md").read_text(), sys.argv[1]), end="")
