"""Guard against double-encoded (mojibake) front-end files.

static/main.css used to start with the bytes C3 AF C2 BB C2 BF: a UTF-8 BOM
encoded twice. Browsers then read the first selector as `ï»¿:root`, which is
invalid, and dropped the whole :root block, so every colour/spacing variable
in the app (--green, --t1, --border, …) was undefined.
"""

import glob
import os
import unittest

_HERE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
FILES = sorted(glob.glob(os.path.join(_HERE, "static", "*.css")) +
               glob.glob(os.path.join(_HERE, "static", "*.js")) +
               glob.glob(os.path.join(_HERE, "templates", "*.html")))

# UTF-8 text that was decoded as Windows-1252 and re-encoded leaves these marks.
MOJIBAKE = ("ï»¿", "â€", "â•", "â”", "â—", "Ã©", "Ã¨", "Ã¶", "Ã¼")


class TestStaticEncoding(unittest.TestCase):
    def test_files_found(self):
        self.assertTrue(any(f.endswith("main.css") for f in FILES))

    def test_no_double_encoded_bom(self):
        for f in FILES:
            with open(f, "rb") as fh:
                head = fh.read(6)
            self.assertNotEqual(head, b"\xc3\xaf\xc2\xbb\xc2\xbf", f"{os.path.basename(f)} starts with a double-encoded BOM")

    def test_no_mojibake(self):
        for f in FILES:
            with open(f, encoding="utf-8-sig") as fh:
                text = fh.read()
            found = [m for m in MOJIBAKE if m in text]
            self.assertEqual(found, [], f"{os.path.basename(f)} contains double-encoded text: {found}")

    def test_main_css_root_block_is_first_rule(self):
        with open(os.path.join(_HERE, "static", "main.css"), encoding="utf-8-sig") as fh:
            self.assertTrue(fh.read().lstrip().startswith(":root {"))

    def test_main_css_glyphs(self):
        with open(os.path.join(_HERE, "static", "main.css"), encoding="utf-8") as fh:
            css = fh.read()
        self.assertIn(".env-badge::before { content:'●';", css)
        self.assertIn(".note-item::before { content:'›';", css)


if __name__ == "__main__":
    unittest.main()
