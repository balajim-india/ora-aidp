import sys

sys.path.insert(0, ".codex-tmp/pptx_deps")

from pptx import Presentation
from pptx.dml.color import RGBColor
from pptx.enum.shapes import MSO_SHAPE
from pptx.enum.text import MSO_ANCHOR, PP_ALIGN
from pptx.util import Inches, Pt


OUTPUT = "reports/AIDP_Two_Job_Cost_Deck_20260731.pptx"

NAVY = RGBColor(20, 45, 91)
BLUE = RGBColor(47, 117, 181)
TEAL = RGBColor(0, 150, 136)
GREEN = RGBColor(54, 135, 74)
ORANGE = RGBColor(237, 125, 49)
PURPLE = RGBColor(112, 48, 160)
LIGHT_BLUE = RGBColor(225, 238, 250)
LIGHT_TEAL = RGBColor(224, 242, 241)
LIGHT_GRAY = RGBColor(242, 244, 247)
MID_GRAY = RGBColor(177, 184, 195)
DARK_GRAY = RGBColor(72, 79, 91)
WHITE = RGBColor(255, 255, 255)


prs = Presentation()
prs.slide_width = Inches(13.333)
prs.slide_height = Inches(7.5)


def rect(slide, x, y, w, h, fill, radius=True, line=None):
    shape_type = MSO_SHAPE.ROUNDED_RECTANGLE if radius else MSO_SHAPE.RECTANGLE
    shape = slide.shapes.add_shape(shape_type, Inches(x), Inches(y), Inches(w), Inches(h))
    shape.fill.solid()
    shape.fill.fore_color.rgb = fill
    shape.line.color.rgb = line or fill
    return shape


def text(slide, x, y, w, h, value, size=16, color=DARK_GRAY, bold=False,
         align=PP_ALIGN.LEFT, valign=MSO_ANCHOR.TOP, font="Aptos",
         margin=0.03):
    box = slide.shapes.add_textbox(Inches(x), Inches(y), Inches(w), Inches(h))
    frame = box.text_frame
    frame.clear()
    frame.margin_left = Inches(margin)
    frame.margin_right = Inches(margin)
    frame.margin_top = Inches(margin)
    frame.margin_bottom = Inches(margin)
    frame.vertical_anchor = valign
    p = frame.paragraphs[0]
    p.alignment = align
    run = p.add_run()
    run.text = value
    run.font.name = font
    run.font.size = Pt(size)
    run.font.bold = bold
    run.font.color.rgb = color
    return box


def kpi(slide, x, label, value, accent, detail=None):
    card = rect(slide, x, 1.22, 2.82, 1.05, WHITE, line=RGBColor(220, 224, 230))
    rect(slide, x, 1.22, 0.09, 1.05, accent, radius=False)
    text(slide, x + 0.20, 1.36, 2.45, 0.24, label.upper(), 10, DARK_GRAY, True)
    text(slide, x + 0.20, 1.61, 2.45, 0.40, value, 23, NAVY, True)
    if detail:
        text(slide, x + 0.20, 2.00, 2.45, 0.18, detail, 9, DARK_GRAY)
    return card


def title_block(slide, title_value, run_id, job_key):
    rect(slide, 0, 0, 13.333, 0.93, NAVY, radius=False)
    text(slide, 0.55, 0.18, 8.6, 0.42, title_value, 24, WHITE, True,
         valign=MSO_ANCHOR.MIDDLE)
    text(slide, 0.57, 0.63, 8.8, 0.19, f"Run ID  {run_id}   •   Job key  {job_key}",
         9, LIGHT_BLUE)
    pill = rect(slide, 11.35, 0.25, 1.35, 0.38, GREEN)
    text(slide, 11.35, 0.25, 1.35, 0.38, "SUCCESS", 11, WHITE, True,
         align=PP_ALIGN.CENTER, valign=MSO_ANCHOR.MIDDLE)
    return pill


def section_label(slide, x, y, value):
    text(slide, x, y, 3.6, 0.25, value.upper(), 11, NAVY, True)
    rect(slide, x, y + 0.28, 0.48, 0.04, BLUE, radius=False)


def timeline(slide, x, y, w, segments, total_minutes, labels):
    bar_h = 0.34
    cursor = x
    for minutes, color in segments:
        seg_w = max(w * minutes / total_minutes, 0.04)
        rect(slide, cursor, y, seg_w, bar_h, color, radius=False)
        cursor += seg_w
    text(slide, x, y - 0.28, 2.0, 0.22, labels[0], 9, DARK_GRAY)
    text(slide, x + w - 2.0, y - 0.28, 2.0, 0.22, labels[1], 9, DARK_GRAY,
         align=PP_ALIGN.RIGHT)
    return cursor


def cost_composition(slide, x, y, w, driver_cost, worker_cost):
    total = driver_cost + worker_cost
    driver_w = w * driver_cost / total
    rect(slide, x, y, driver_w, 0.26, BLUE, radius=False)
    rect(slide, x + driver_w, y, w - driver_w, 0.26, TEAL, radius=False)
    rect(slide, x, y + 0.43, 0.13, 0.13, BLUE, radius=False)
    text(slide, x + 0.20, y + 0.37, 2.55, 0.24,
         f"Driver  ${driver_cost:.4f}", 10, DARK_GRAY, True)
    rect(slide, x + 2.72, y + 0.43, 0.13, 0.13, TEAL, radius=False)
    text(slide, x + 2.92, y + 0.37, 2.55, 0.24,
         f"Workers  ${worker_cost:.4f}", 10, DARK_GRAY, True)


def footer(slide, source_note):
    rect(slide, 0.48, 7.13, 12.37, 0.02, MID_GRAY, radius=False)
    text(slide, 0.50, 7.20, 9.8, 0.16,
         "List-price estimate at $0.001/AIDPU • OCI Cost Management is the authoritative billing source",
         8, DARK_GRAY)
    text(slide, 10.15, 7.20, 2.65, 0.16, source_note, 8, DARK_GRAY,
         align=PP_ALIGN.RIGHT)


def info_row(slide, x, y, label, value, value_color=DARK_GRAY):
    text(slide, x, y, 1.55, 0.24, label, 10, DARK_GRAY, True)
    text(slide, x + 1.55, y, 3.65, 0.24, value, 10, value_color)


# Slide 1
slide = prs.slides.add_slide(prs.slide_layouts[6])
slide.background.fill.solid()
slide.background.fill.fore_color.rgb = RGBColor(249, 250, 252)
title_block(
    slide,
    "Job 1  |  AI Tool FL Queries Run",
    "1cf65776-76f4-4510-88a8-02407be17498",
    "2bb86120-a4e4-459a-8476-209c26506a31",
)
kpi(slide, 0.55, "Workload Cost", "$0.0695", BLUE, "69.5041 AIDP Units")
kpi(slide, 3.57, "Observed Compute", "10.12 min", TEAL, "of 15.37 min workflow")
kpi(slide, 6.59, "Peak Workers", "1", ORANGE, "AMD worker")
kpi(slide, 9.61, "Peak Rate", "412", PURPLE, "AIDPU per hour")

section_label(slide, 0.60, 2.58, "Compute timeline")
text(slide, 8.55, 2.57, 4.15, 0.24,
     "Workflow start 10:00:00 IST  •  End 10:15:21 IST", 9, DARK_GRAY,
     align=PP_ALIGN.RIGHT)
timeline(
    slide, 0.62, 3.08, 12.05,
    [(5.2436, MID_GRAY), (10.1220, BLUE)],
    15.3656,
    ("10:00", "10:15"),
)
text(slide, 0.62, 3.49, 4.0, 0.23, "Orchestration  5.24 min", 10, DARK_GRAY, True)
text(slide, 4.78, 3.49, 4.2, 0.23, "Driver + 1 worker  10.12 min", 10, BLUE, True)

left = rect(slide, 0.55, 4.00, 6.00, 2.80, WHITE, line=RGBColor(220, 224, 230))
section_label(slide, 0.82, 4.23, "Cluster and calculation")
info_row(slide, 0.82, 4.68, "Cluster", "ai_tool_FL_queries_db")
info_row(slide, 0.82, 4.98, "Driver", "AMD  •  2 OCPU  •  32 GB  = 230 AIDPU/hr")
info_row(slide, 0.82, 5.28, "Worker", "AMD  •  2 OCPU  •  16 GB  = 182 AIDPU/hr")
info_row(slide, 0.82, 5.58, "Rate", "230 + 182 = 412 AIDPU/hr", NAVY)
formula = rect(slide, 0.82, 6.02, 5.45, 0.53, LIGHT_BLUE, line=LIGHT_BLUE)
text(slide, 0.94, 6.13, 5.20, 0.28,
     "412 × (10.12195 ÷ 60) × $0.001  =  $0.0695",
     13, NAVY, True, align=PP_ALIGN.CENTER, valign=MSO_ANCHOR.MIDDLE)

right = rect(slide, 6.79, 4.00, 5.98, 2.80, WHITE, line=RGBColor(220, 224, 230))
section_label(slide, 7.06, 4.23, "Cost composition and finding")
cost_composition(slide, 7.06, 4.74, 5.42, 0.0388, 0.0307)
callout = rect(slide, 7.06, 5.55, 5.42, 0.96, LIGHT_TEAL, line=LIGHT_TEAL)
text(slide, 7.24, 5.70, 5.05, 0.62,
     "The second configured cluster, ai_tool_FL_queries_glue, was not activated: "
     "its task was gated by a false IF/ELSE outcome.",
     11, DARK_GRAY, False, valign=MSO_ANCHOR.MIDDLE)
footer(slide, "Source: AIDP run + driver logs")


# Slide 2
slide = prs.slides.add_slide(prs.slide_layouts[6])
slide.background.fill.solid()
slide.background.fill.fore_color.rgb = RGBColor(249, 250, 252)
title_block(
    slide,
    "Job 2  |  Sigmoid Transaction Budget Monitoring",
    "c50abebe-7100-4ebb-919a-8dace78ec204",
    "c5b024e8-0767-47f0-982a-702bf301f3a5",
)
kpi(slide, 0.55, "Workload Cost", "$2.0559", BLUE, "2,055.9012 AIDP Units")
kpi(slide, 3.57, "Observed Compute", "21.73 min", TEAL, "of 27.45 min workflow")
kpi(slide, 6.59, "Peak Workers", "25", ORANGE, "fixed ARM workers")
kpi(slide, 9.61, "Peak Rate", "5,916", PURPLE, "AIDPU per hour")

section_label(slide, 0.60, 2.58, "Compute timeline")
text(slide, 8.55, 2.57, 4.15, 0.24,
     "Workflow start 10:52:00 IST  •  End 11:19:27 IST", 9, DARK_GRAY,
     align=PP_ALIGN.RIGHT)
timeline(
    slide, 0.62, 3.08, 12.05,
    [(5.7211, MID_GRAY), (0.9637, ORANGE), (0.1824, PURPLE), (20.5862, TEAL)],
    27.4534,
    ("10:52", "11:19"),
)
text(slide, 0.62, 3.49, 2.65, 0.23, "Orchestration  5.72 min", 10, DARK_GRAY, True)
text(slide, 3.15, 3.49, 3.35, 0.23, "Startup + registration  1.15 min", 10, ORANGE, True)
text(slide, 6.60, 3.49, 4.60, 0.23, "Driver + 25 workers  20.59 min", 10, TEAL, True)

left = rect(slide, 0.55, 4.00, 6.00, 2.80, WHITE, line=RGBColor(220, 224, 230))
section_label(slide, 0.82, 4.23, "Cluster and calculation")
info_row(slide, 0.82, 4.68, "Cluster", "Subhadip_Sigmoid_Monitoring_cluster")
info_row(slide, 0.82, 4.98, "Driver", "ARM  •  16 OCPU  •  128 GB  = 816 AIDPU/hr")
info_row(slide, 0.82, 5.28, "Workers", "25 × (4 OCPU + 32 GB)  = 5,100 AIDPU/hr")
info_row(slide, 0.82, 5.58, "Peak rate", "816 + 5,100 = 5,916 AIDPU/hr", NAVY)
formula = rect(slide, 0.82, 6.02, 5.45, 0.53, LIGHT_BLUE, line=LIGHT_BLUE)
text(slide, 0.94, 6.13, 5.20, 0.28,
     "2,055.9012 AIDP Units × $0.001  =  $2.0559",
     13, NAVY, True, align=PP_ALIGN.CENTER, valign=MSO_ANCHOR.MIDDLE)

right = rect(slide, 6.79, 4.00, 5.98, 2.80, WHITE, line=RGBColor(220, 224, 230))
section_label(slide, 7.06, 4.23, "Cost composition and finding")
cost_composition(slide, 7.06, 4.74, 5.42, 0.2956, 1.7603)
callout = rect(slide, 7.06, 5.55, 5.42, 0.96, LIGHT_TEAL, line=LIGHT_TEAL)
text(slide, 7.24, 5.68, 5.05, 0.66,
     "All 25 workers registered. The calculation integrates the driver-only and "
     "worker-ramp intervals, avoiding $0.651 of overstatement from charging the "
     "full workflow wall time at peak capacity.",
     11, DARK_GRAY, False, valign=MSO_ANCHOR.MIDDLE)
footer(slide, "Source: AIDP run + 25 executor timestamps")


prs.save(OUTPUT)

# Structural validation.
check = Presentation(OUTPUT)
assert len(check.slides) == 2
assert all(len(slide.shapes) > 20 for slide in check.slides)
print(OUTPUT)
