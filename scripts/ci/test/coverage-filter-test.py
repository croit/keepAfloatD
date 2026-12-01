#!/usr/bin/env python3
"""Self-test for coverage-filter.py: test code leaves the report, production lines keep their hits."""

import pathlib
import subprocess
import sys
import tempfile
import xml.etree.ElementTree as ET

FILTER = pathlib.Path(__file__).with_name("coverage-filter.py")

SOURCES = {
    "src/main.rs": (
        "mod health;\n"
        "#[cfg(test)]\n"
        "mod cluster_test;\n"
        "#[cfg(test)]\n"
        '#[path = "elsewhere.rs"]\n'
        "mod renamed;\n"
    ),
    # Lines: production 1-2, a test module 4-11 whose braces hide in a string, a character, a
    # comment and a raw string, production 12-14 between the two test modules, a test function 15-18,
    # a second test module 19-22, and production after a `#[cfg(not(test))]` item 23-25.
    "src/health.rs": (
        "fn probe() {}\n"                      # 1
        "fn spare() {}\n"                      # 2
        "#[cfg(test)]\n"                       # 3
        "#[allow(dead_code)]\n"                # 4
        "mod test_wire {\n"                    # 5
        '    const OPEN: &str = "{";\n'        # 6
        "    const BRACE: char = '{';\n"       # 7
        "    // a stray } in a comment\n"      # 8
        '    const RAW: &str = r#"}"#;\n'      # 9
        "    fn generic<'a, T>(_: &'a T) {}\n" # 10
        "}\n"                                  # 11
        "fn between() {\n"                     # 12
        "    probe();\n"                       # 13
        "}\n"                                  # 14
        "#[cfg(test)]\n"                       # 15
        "fn helper() -> [u8; 2] {\n"           # 16
        "    [1, 2]\n"                         # 17
        "}\n"                                  # 18
        "#[cfg(test)]\n"                       # 19
        "mod tests {\n"                        # 20
        "    fn probes() {}\n"                 # 21
        "}\n"                                  # 22
        "#[cfg(not(test))]\n"                  # 23
        "fn not_test() {}\n"                   # 24
        "fn last() {}\n"                       # 25
    ),
    # A field ends at its comma, a statement and an item at their own end, whatever commas a type or
    # a generic list carries.
    "src/literal.rs": (
        "fn build() -> S {\n"     # 1
        "    S {\n"               # 2
        "        a: 1,\n"         # 3
        "        #[cfg(test)]\n"  # 4
        "        b: 2,\n"         # 5
        "        c: 3,\n"         # 6
        "    }\n"                 # 7
        "}\n"                     # 8
        "fn tail() {\n"           # 9
        "    #[cfg(test)]\n"      # 10
        "    let pair: (u8,\n"    # 11
        "        u8) = (1, 2);\n" # 12
        "    run();\n"            # 13
        "}\n"                     # 14
        "#[cfg(test)]\n"          # 15
        "fn generic<A,\n"         # 16
        "    B>() {}\n"           # 17
        "fn after() {}\n"         # 18
        "struct Last {\n"         # 19
        "    #[cfg(test)]\n"      # 20
        "    seen: u8\n"          # 21
        "}\n"                     # 22
    ),
    # Attribute text inside a literal or a comment is not an attribute.
    "src/quoted.rs": (
        'const DOC: &str = r#"\n'   # 1
        "#[cfg(test)]\n"            # 2
        '"#;\n'                     # 3
        "fn uncovered() {}\n"       # 4
        "/*\n"                      # 5
        "#[cfg(test)]\n"            # 6
        "*/\n"                      # 7
        "fn also() {}\n"            # 8
        '#[path = "before.rs"]\n'   # 9
        "#[cfg(test)]\n"            # 10
        "mod helpers;\n"            # 11
    ),
    "src/before.rs": "fn helper() {}\n",
    "src/cluster_test.rs": "fn helper() {}\n",
    "src/cluster_test/fixtures.rs": "fn generic<T>() {}\n",
    "src/elsewhere.rs": "fn helper() {}\n",
}


def cobertura(classes):
    root = ET.Element("coverage", {"line-rate": "0", "lines-covered": "0", "lines-valid": "0"})
    package = ET.SubElement(ET.SubElement(root, "packages"), "package", {"line-rate": "0"})
    holder = ET.SubElement(package, "classes")
    for filename, lines in classes.items():
        cls = ET.SubElement(holder, "class", {"filename": filename, "line-rate": "0"})
        container = ET.SubElement(cls, "lines")
        for number, hits in lines.items():
            for each in hits if isinstance(hits, tuple) else (hits,):
                ET.SubElement(container, "line", {"number": str(number), "hits": str(each)})
    return ET.tostring(root, encoding="unicode")


def main():
    with tempfile.TemporaryDirectory() as directory:
        root = pathlib.Path(directory)
        for relative, text in SOURCES.items():
            (root / relative).parent.mkdir(parents=True, exist_ok=True)
            (root / relative).write_text(text)
        every_line = {number: 1 for number in range(1, 26)}
        # llvm-cov repeats a line once per region on it; one covered entry covers the line.
        every_line.update({1: (0, 3), 2: (0, 0), 13: 0})
        (root / "in.xml").write_text(cobertura({
            "src/health.rs": every_line,
            "src/literal.rs": {number: 1 for number in range(1, 23)},
            "src/quoted.rs": {1: 1, 4: 0, 8: 0},
            "src/before.rs": {1: 0},
            "src/cluster_test.rs": {1: 1},
            "src/cluster_test/fixtures.rs": {1: 0},
            "src/elsewhere.rs": {1: 0},
        }))
        subprocess.run(
            [sys.executable, "-B", str(FILTER), "--root", str(root), str(root / "in.xml"), str(root / "out.xml")],
            check=True,
        )
        report = ET.parse(root / "out.xml").getroot()
        classes = {cls.get("filename"): cls for cls in report.iter("class")}

        assert set(classes) == {"src/health.rs", "src/literal.rs", "src/quoted.rs"}, f"files kept: {sorted(classes)}"
        quoted = sorted({int(line.get("number")) for line in classes["src/quoted.rs"].iter("line")})
        assert quoted == [1, 4, 8], f"quoted.rs keeps lines {quoted}, want every production line"
        literal = sorted({int(line.get("number")) for line in classes["src/literal.rs"].iter("line")})
        want = [1, 2, 3, 6, 7, 8, 9, 13, 14, 18, 19, 22]
        assert literal == want, f"literal.rs keeps lines {literal}, want the production ones {want}"
        kept = sorted({int(line.get("number")) for line in classes["src/health.rs"].iter("line")})
        want = [1, 2, 12, 13, 14, 23, 24, 25]
        assert kept == want, f"health.rs keeps lines {kept}, want the production ones {want}"
        assert classes["src/health.rs"].get("line-rate") == "0.75", classes["src/health.rs"].attrib
        assert (report.get("lines-covered"), report.get("lines-valid")) == ("19", "23"), report.attrib
        assert report.get("line-rate") == "0.826086956521739", report.attrib
    print("coverage filter regression checks passed")


if __name__ == "__main__":
    main()
