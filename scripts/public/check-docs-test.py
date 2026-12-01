#!/usr/bin/env python3
"""Regression checks for public documentation boundaries."""
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

CHECKER = Path(__file__).with_name('check-docs.py')

class PublicDocumentationTests(unittest.TestCase):
    def check(self, files):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            for name, text in files.items():
                path = root / name
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_bytes(text if isinstance(text, bytes) else text.encode())
            return subprocess.run([sys.executable, str(CHECKER), str(root)],
                                  capture_output=True, text=True, timeout=5)

    def test_rejects_internal_controller_references(self):
        for text in ('Application may render YAML', 'application UI generated the file',
                     'without application', "application's controller", 'croitd', 'nfs-croit'):
            with self.subTest(text=text):
                result = self.check({'docs/operations.md': text})
                self.assertEqual(result.returncode, 1, result.stderr)
                self.assertIn('docs/operations.md:1', result.stderr)

    def test_rejects_private_registry(self):
        result = self.check({'docs/release.md': 'oci.croit.io/croit/os@sha256:example'})
        self.assertEqual(result.returncode, 1, result.stderr)

    def test_preserves_generic_technical_terminology(self):
        result = self.check({'README.md': 'local application of a Raft entry\n'
                             'application-layer load balancer\napplication state\n'
                             'an application frame\n'})
        self.assertEqual(result.returncode, 0, result.stderr)

    def test_checks_root_and_nested_markdown(self):
        for name in ('README.md', 'docs/blog/example.md', 'guide.MD'):
            with self.subTest(name=name):
                result = self.check({name: 'first line\nApplication identity'})
                self.assertEqual(result.returncode, 1, result.stderr)
                self.assertIn(name + ':2', result.stderr)

    def test_diagnostic_does_not_echo_sensitive_line(self):
        result = self.check({'docs/test.md': 'Application identity: sensitive-fixture-value'})
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertNotIn('sensitive-fixture-value', result.stdout + result.stderr)

    def test_code_fixtures_are_not_documentation(self):
        result = self.check({'tests/example.py': 'Application identity', 'README.md': 'standalone'})
        self.assertEqual(result.returncode, 0, result.stderr)

    def test_requires_existing_directory(self):
        with tempfile.TemporaryDirectory() as temporary:
            result = subprocess.run([sys.executable, str(CHECKER), temporary + '/missing'],
                                    capture_output=True, text=True, timeout=5)
        self.assertEqual(result.returncode, 2, result.stderr)

    def test_invalid_encoding_fails_closed(self):
        self.assertEqual(self.check({'README.md': bytes([255])}).returncode, 2)

if __name__ == '__main__':
    unittest.main()