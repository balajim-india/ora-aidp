from pptx import Presentation
from pptx.util import Inches, Pt
from pptx.dml.color import RGBColor
from pptx.enum.shapes import MSO_SHAPE
from pptx.enum.text import PP_ALIGN, MSO_ANCHOR


OUT = "Codex_AIDP_PreSales_Integration.pptx"

NAVY = "111827"
INK = "18212F"
MUTED = "64748B"
WHITE = "FFFFFF"
SOFT = "F5F7FA"
LINE = "D8DEE9"
ORACLE = "C74634"
TEAL = "007C82"
BLUE = "2563EB"
GREEN = "15803D"


def rgb(hex_value):
    return RGBColor.from_string(hex_value)


def box(slide, x, y, w, h, fill, radius=True, line=None):
    shape = slide.shapes.add_shape(
        MSO_SHAPE.ROUNDED_RECTANGLE if radius else MSO_SHAPE.RECTANGLE,
        Inches(x), Inches(y), Inches(w), Inches(h)
    )
    shape.fill.solid(); shape.fill.fore_color.rgb = rgb(fill)
    shape.line.color.rgb = rgb(line or fill)
    if radius:
        shape.adjustments[0] = 0.12
    return shape


def text(slide, value, x, y, w, h, size, color=INK, bold=False, font="Aptos", align=PP_ALIGN.LEFT):
    tb = slide.shapes.add_textbox(Inches(x), Inches(y), Inches(w), Inches(h))
    tf = tb.text_frame; tf.clear(); tf.word_wrap = True
    tf.margin_left = tf.margin_right = 0
    tf.margin_top = tf.margin_bottom = 0
    p = tf.paragraphs[0]; p.alignment = align
    r = p.add_run(); r.text = value
    r.font.name = font; r.font.size = Pt(size); r.font.bold = bold; r.font.color.rgb = rgb(color)
    return tb


def centered_icon(slide, label, x, y, fill, font_size=14):
    s = box(slide, x, y, 0.46, 0.46, fill)
    s.text_frame.clear(); s.text_frame.vertical_anchor = MSO_ANCHOR.MIDDLE
    p = s.text_frame.paragraphs[0]; p.alignment = PP_ALIGN.CENTER
    r = p.add_run(); r.text = label
    r.font.name = "Aptos Display"; r.font.size = Pt(font_size); r.font.bold = True; r.font.color.rgb = rgb(WHITE)


prs = Presentation()
prs.slide_width = Inches(13.333)
prs.slide_height = Inches(7.5)
slide = prs.slides.add_slide(prs.slide_layouts[6])

# Background and top brand line
bg = slide.background.fill; bg.solid(); bg.fore_color.rgb = rgb(WHITE)
box(slide, 0, 0, 13.333, 0.12, ORACLE, False)

# Header
text(slide, "CODEX + ORACLE AI DATA PLATFORM", 0.55, 0.36, 5.3, 0.28, 12, ORACLE, True)
text(slide, "Give every AI-DP team an AI-native delivery engine", 0.55, 0.68, 9.7, 0.55, 27, NAVY, True, "Aptos Display")
text(slide, "Codex turns natural-language intent into build, test, and delivery work across AI/ML, data engineering, and application development on AI-DP.", 0.55, 1.30, 11.8, 0.38, 12.5, MUTED)

# Value proposition strip
box(slide, 0.55, 1.88, 12.23, 0.76, NAVY)
text(slide, "THE CUSTOMER OUTCOME", 0.83, 2.10, 1.9, 0.2, 10, "BFD1FF", True)
text(slide, "Describe the outcome. Codex helps teams build, validate, and iterate on AI-DP—faster.", 2.62, 2.04, 9.55, 0.3, 16.5, WHITE, True)

# Three stages
cards = [
    ("01", "Plan in plain language", "Ask for an ETL pipeline, ML experiment,\nor data product in the language of the business.", BLUE, "Intent → actionable plan"),
    ("02", "Build with AI assistance", "Generate and refine notebooks, Spark code,\nSQL, tests, docs, and deployment assets.", TEAL, "Accelerated delivery"),
    ("03", "Test & improve continuously", "Run on AI-DP, inspect failures, and iterate\nwith evidence and guardrails in the loop.", GREEN, "Higher-quality releases"),
]
for i, (num, title, body, accent, outcome) in enumerate(cards):
    x = 0.55 + i * 4.12
    box(slide, x, 3.03, 3.72, 2.35, SOFT, True, LINE)
    centered_icon(slide, num, x + 0.24, 3.29, accent, 11)
    text(slide, title, x + 0.82, 3.32, 2.45, 0.25, 17, INK, True)
    text(slide, body, x + 0.24, 3.83, 3.19, 0.68, 11.3, MUTED)
    box(slide, x + 0.24, 4.82, 3.16, 0.31, WHITE, True, LINE)
    text(slide, outcome, x + 0.39, 4.90, 2.86, 0.14, 9.2, accent, True)

# Connector arrows
for x in (4.32, 8.44):
    text(slide, "›", x, 4.00, 0.18, 0.35, 27, MUTED, False, "Aptos Display", PP_ALIGN.CENTER)

# Bottom proof / sales motion
box(slide, 0.55, 5.74, 12.23, 1.13, "FFF7F5", True, "F3C8BF")
text(slide, "WHY IT LANDS IN PRE-SALES", 0.82, 6.01, 2.42, 0.2, 10, ORACLE, True)
text(slide, "Make AI-DP tangible from the first workshop:", 3.06, 5.91, 4.2, 0.24, 13.2, NAVY, True)
text(slide, "ask, build, test", 7.22, 5.91, 1.55, 0.24, 13.2, ORACLE, True)
text(slide, "•  Prototype a use case live\n•  Shorten backlog-to-demo time\n•  Align business and engineering", 3.06, 6.26, 6.1, 0.42, 10.3, MUTED)
text(slide, "Suggested offer: AI-DP\nUse-Case Build Sprint", 9.39, 5.96, 2.72, 0.48, 11.2, NAVY, True)
text(slide, "A focused path from idea to validated working solution", 9.39, 6.52, 2.80, 0.16, 8.9, MUTED)

text(slide, "AI-DP = Oracle AI Data Platform  |  Codex is positioned as the natural-language engineering copilot layer.", 0.55, 7.12, 10.7, 0.15, 8.2, MUTED)
text(slide, "PRE-SALES OVERVIEW", 11.20, 7.12, 1.55, 0.15, 8.2, MUTED, True, align=PP_ALIGN.RIGHT)

prs.core_properties.title = "Codex + Oracle AI Data Platform"
prs.core_properties.subject = "Pre-sales AI-DP development acceleration overview"
prs.core_properties.author = "Codex"
prs.save(OUT)
print(OUT)
