"""Pack the page into one file that opens anywhere. python -m wet.build"""

import base64
import json
import re
from pathlib import Path

HERE = Path(__file__).resolve().parent


def page():
    def read(name):
        return (HERE / name).read_text(encoding="utf-8")

    def font(name):
        return base64.b64encode((HERE / "page" / name).read_bytes()).decode()

    code = re.sub(r"^export ", "", read("late.js") + read("page/page.js"), flags=re.M)
    out = read("page/source.html")
    parts = {
        "@@SHOW@@": font("WetPaint.woff2"),
        "@@TEXT@@": font("Rubik.woff2"),
        "@@DATA@@": json.dumps(json.loads(read("reports.json")), separators=(",", ":")),
        "@@CODE@@": code,
    }
    for key, value in parts.items():
        out = out.replace(key, value)
    return out


if __name__ == "__main__":
    (HERE / "index.html").write_text(page(), encoding="utf-8", newline="\n")
