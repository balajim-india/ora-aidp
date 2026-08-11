from pptx import Presentation
from pathlib import Path


DECK = Path("2026-07-23 Internal Sales Engineering Webinar - Codex on AI Data Platform.pptx")
OLD = "Give your agent flows access to thousands of tools from Oracle and non-Oracle MCP servers "
NEW = "Interact with AI Data Platform through agents that understand intent and coordinate governed work across data, AI, and engineering services."

prs = Presentation(DECK)
replaced = 0
for slide in prs.slides:
    for shape in slide.shapes:
        if getattr(shape, "text", "") == OLD:
            shape.text = NEW
            replaced += 1

if replaced != 1:
    raise RuntimeError(f"Expected one matching statement; found {replaced}.")
prs.save(DECK)
print(f"Updated {DECK} ({replaced} statement replaced)")
