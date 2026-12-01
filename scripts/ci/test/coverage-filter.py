#!/usr/bin/env python3
"""Remove test code from llvm-cov's Cobertura report, so the floors measure production code.

llvm-cov counts every instrumented line, test functions included. Test code is every item under
`#[cfg(test)]`, found in the sources: the item's own lines, and for an out-of-line module the files
it lives in. Symbols are not consulted, because a generic instantiation names the types it was
instantiated with, which can be test types for production code.
"""

import argparse
import bisect
import pathlib
import re
import xml.etree.ElementTree as ET

CFG_TEST = "#[cfg(test)]"
PATH = re.compile(r'#\[path\s*=\s*"([^"]+)"\]')
PRECEDING_ATTRIBUTES = re.compile(r"(?:#\[[^\]]*\]\s*)+$")
OUT_OF_LINE = re.compile(r"(?:pub(?:\([^)]*\))?\s+)?mod\s+(\w+)\s*;\s*$")
OPENING, CLOSING = "([{", ")]}"
ATTRIBUTES = re.compile(r"(?:\s*#\[[^\]]*\])*\s*")
# An item or a statement ends at its `;` or its block; its header may hold commas outside any
# bracket, in a generic list or a type. Anything else under the attribute is a field, an argument or
# a match arm, which a comma or the enclosing bracket ends.
ITEM = re.compile(
    r"(?:pub(?:\([^)]*\))?\s+)?(?:(?:async|const|unsafe|extern(?:\s+\"[^\"]*\")?)\s+)*"
    r"(?:mod|fn|impl|struct|enum|union|trait|type|use|static|const|let|macro_rules!)\b"
)


def skip(text, index):
    """The index just past a comment or literal starting at `index`, or `index` if none does."""
    if text.startswith("//", index):
        end = text.find("\n", index)
        return len(text) if end < 0 else end
    if text.startswith("/*", index):
        depth, index = 1, index + 2
        while depth and index < len(text):
            if text.startswith("/*", index):
                depth, index = depth + 1, index + 2
            elif text.startswith("*/", index):
                depth, index = depth - 1, index + 2
            else:
                index += 1
        return index
    raw = re.match(r'b?r(#*)"', text[index:index + 260])
    if raw and (index == 0 or not (text[index - 1].isalnum() or text[index - 1] == "_")):
        closing = '"' + raw.group(1)
        end = text.find(closing, index + raw.end())
        return len(text) if end < 0 else end + len(closing)
    if text[index] == '"':
        index += 1
        while index < len(text) and text[index] != '"':
            index += 2 if text[index] == "\\" else 1
        return index + 1
    if text[index] == "'":
        if text.startswith("\\", index + 1):
            end = text.find("'", index + 2)
            return index + 1 if end < 0 else end + 1
        if text.startswith("'", index + 2):
            return index + 3
    return index


def item_end(text, index):
    """The index of the last character of the item or field starting at `index`."""
    body = index + ATTRIBUTES.match(text, index).end() - index
    commas_end = not ITEM.match(text, body)
    depth, opened, last = 0, False, index
    while index < len(text):
        past = skip(text, index)
        if past != index:
            last, index = past - 1, past
            continue
        char = text[index]
        if char in OPENING:
            opened = opened or (depth == 0 and char == "{")
            depth += 1
        elif char in CLOSING:
            if depth == 0:
                return last
            depth -= 1
            if depth == 0 and char == "}" and opened:
                return index
        elif depth == 0 and (char == ";" or (char == "," and commas_end)):
            return index
        if not char.isspace():
            last = index
        index += 1
    return len(text) - 1


def cfg_test_attributes(text):
    """The offsets of every `#[cfg(test)]` outside comments and literals."""
    found, index = [], 0
    while index < len(text):
        past = skip(text, index)
        if past != index:
            index = past
        elif text.startswith(CFG_TEST, index):
            found.append(index)
            index += len(CFG_TEST)
        else:
            index += 1
    return found


def test_items(source, root):
    """The line spans of `source`'s items under `#[cfg(test)]`, and the files their modules live in.

    A file entry ending in `/` stands for every file below that directory.
    """
    text = source.read_text(encoding="utf-8")
    starts = [0] + [match.end() for match in re.finditer("\n", text)]
    line = lambda offset: bisect.bisect_right(starts, offset)
    spans, files = [], set()
    for start in cfg_test_attributes(text):
        after = start + len(CFG_TEST)
        end = item_end(text, after)
        spans.append((line(start), line(end)))
        item = re.sub(r"#\[[^\]]*\]", "", text[after:end + 1]).strip()
        module = OUT_OF_LINE.match(item)
        if module:
            before = PRECEDING_ATTRIBUTES.search(text[:start])
            attributes = (before.group(0) if before else "") + text[after:end + 1]
            path = PATH.search(attributes)
            files.update(module_files(source.relative_to(root), module.group(1), path and path.group(1)))
    return spans, files


def module_files(source, name, path):
    """Where an out-of-line module declared in `source` lives, as `test_items` describes it."""
    if path is not None:
        target = source.parent / path
        return {target.as_posix(), target.with_suffix("").as_posix() + "/"}
    parent = source.parent if source.name in ("main.rs", "lib.rs", "mod.rs") else source.with_suffix("")
    return {(parent / f"{name}.rs").as_posix(), (parent / name).as_posix() + "/"}


def in_files(relative, files):
    return relative in files or any(entry.endswith("/") and relative.startswith(entry) for entry in files)


def rate(covered, valid):
    return "1" if valid == 0 else format(covered / valid, ".15g")


def strip(report, spans, files):
    totals = [0, 0]
    for package in report.iter("package"):
        package_totals = [0, 0]
        for holder in package.iter("classes"):
            for cls in list(holder):
                filename = cls.get("filename")
                if in_files(filename, files):
                    holder.remove(cls)
                    continue
                excluded = spans.get(filename, [])
                # llvm-cov lists a line once per region on it, and rates the line covered when any
                # of those entries is.
                kept = {}
                for container in cls.iter("lines"):
                    for line in list(container):
                        number = int(line.get("number"))
                        if any(first <= number <= last for first, last in excluded):
                            container.remove(line)
                        else:
                            kept[number] = kept.get(number, False) or int(line.get("hits")) > 0
                if not kept:
                    holder.remove(cls)
                    continue
                covered = sum(kept.values())
                cls.set("line-rate", rate(covered, len(kept)))
                package_totals[0] += covered
                package_totals[1] += len(kept)
        package.set("line-rate", rate(*package_totals))
        totals[0] += package_totals[0]
        totals[1] += package_totals[1]
    report.set("line-rate", rate(*totals))
    report.set("lines-covered", str(totals[0]))
    report.set("lines-valid", str(totals[1]))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=pathlib.Path, default=pathlib.Path.cwd())
    parser.add_argument("cobertura", type=pathlib.Path, help="llvm-cov Cobertura report")
    parser.add_argument("output", type=pathlib.Path)
    args = parser.parse_args()

    spans, files = {}, set()
    for source in sorted((args.root / "src").rglob("*.rs")):
        found, declared = test_items(source, args.root)
        spans[source.relative_to(args.root).as_posix()] = found
        files.update(declared)
    tree = ET.parse(args.cobertura)
    strip(tree.getroot(), spans, files)
    tree.write(args.output, encoding="utf-8", xml_declaration=True)


if __name__ == "__main__":
    main()
