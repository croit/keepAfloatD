#!/usr/bin/env python3
"""Check exported Markdown for known private deployment references.

This is a publication boundary check, not a general secret scanner. Technical
uses of the word application remain valid documentation.
"""
import argparse
from pathlib import Path
import re
import sys

RULES = (
    ('private service', re.compile(r'\b(?:croitd|nfs-croit)\b', re.IGNORECASE)),
    ('private registry', re.compile(r'\boci[.]croit[.]io\b', re.IGNORECASE)),
    ('controller detail', re.compile(
        r"\bapplication(?:['\u2019]s\b|\s+(?:UI|container|identity|build|source|template|"
        r"automatically|may\s+clamp|may\s+render|code)\b)|"
        r'\bwithout\s+application\s*(?=[.,;\n]|$)', re.IGNORECASE)),
)


def check(root):
    failed = False
    for path in sorted(root.rglob('*')):
        if path.suffix.lower() != '.md' or not path.is_file():
            continue
        text = path.read_text(encoding='utf-8')
        for category, pattern in RULES:
            for match in pattern.finditer(text):
                line = text.count('\n', 0, match.start()) + 1
                print(f'{path.relative_to(root)}:{line}: public documentation contains {category}',
                      file=sys.stderr)
                failed = True
    return 1 if failed else 0


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('tree', type=Path, help='exported tree, not the private working copy')
    args = parser.parse_args()
    if not args.tree.is_dir():
        parser.error('exported tree must be an existing directory')
    try:
        return check(args.tree)
    except (OSError, UnicodeError):
        print('Cannot read public documentation', file=sys.stderr)
        return 2


if __name__ == '__main__':
    sys.exit(main())