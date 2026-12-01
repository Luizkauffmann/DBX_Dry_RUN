"""Inline styles.css, app.js and data/demo.json into one HTML file (docs/index.html) for GitHub Pages or sharing."""
import json, pathlib
root = pathlib.Path(__file__).resolve().parents[1]
st = root / "app" / "static"
html = (st / "index.html").read_text()
css = (st / "styles.css").read_text()
js = (st / "app.js").read_text()
data = (st / "data" / "demo.json").read_text()
html = html.replace('<link rel="stylesheet" href="styles.css">', f"<style>\n{css}\n</style>")
html = html.replace('<script src="app.js"></script>', f"<script>window.DEMO_DATA = {data};</script>\n<script>\n{js}\n</script>")
out = root / "docs" / "index.html"
out.write_text(html)
print("wrote", out, len(html) // 1024, "KB")
