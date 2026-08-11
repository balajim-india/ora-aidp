"""Append a Codex + AI-DP sales-engineering slide using slide 21 as its visual template."""
from copy import deepcopy
from pathlib import Path
from pptx import Presentation
from pptx.enum.text import PP_ALIGN
from pptx.opc.constants import RELATIONSHIP_TYPE as RT
from pptx.util import Pt


SOURCE = Path(r"C:\Users\Param\Downloads\2026-07-23 Internal Sales Engineering Webinar - EBS Resident Agents on AI Data Platform.pptx")
OUTPUT = Path("2026-07-23 Internal Sales Engineering Webinar - Codex on AI Data Platform.pptx")
TEMPLATE_SLIDE_INDEX = 20  # Slide 21: the existing Claude Code & Codex workbench-engineer slide.


def copy_slide(prs, source_slide):
    # This deck exposes one custom master layout rather than PowerPoint's usual set.
    target = prs.slides.add_slide(prs.slide_layouts[0])
    for shape in source_slide.shapes:
        target.shapes._spTree.insert_element_before(deepcopy(shape.element), "p:extLst")
    for rel in source_slide.part.rels.values():
        if rel.reltype != RT.NOTES_SLIDE:
            if rel.is_external:
                target.part.relate_to(rel.target_ref, rel.reltype, is_external=True)
            else:
                target.part.relate_to(rel.target_part, rel.reltype)
    return target


def set_text(shape, value, size=None, bold=None):
    tf = shape.text_frame
    tf.clear()
    for paragraph_index, line in enumerate(value.split("\n")):
        paragraph = tf.paragraphs[0] if paragraph_index == 0 else tf.add_paragraph()
        paragraph.alignment = PP_ALIGN.LEFT
        run = paragraph.add_run()
        run.text = line
        if size:
            run.font.size = Pt(size)
        if bold is not None:
            run.font.bold = bold


prs = Presentation(SOURCE)
slide = copy_slide(prs, prs.slides[TEMPLATE_SLIDE_INDEX])

# Preserve the exact existing layout: title, subtitle, supporting text, visual, and footer.
set_text(slide.shapes[1], "Accelerate AI-DP development with Codex", 27, True)
set_text(slide.shapes[2], str(len(prs.slides)), 10)
set_text(slide.shapes[4], "Skills-based Oracle AI Data Platform workbench engineer agent for Codex", 20, True)
set_text(slide.shapes[5], "Natural language → AI-DP action → governed, testable delivery", 12)
set_text(
    slide.shapes[8],
    "Operate the entire platform in plain English\n\n"
    "Start with the outcome—not the implementation details.\n"
    "Build ETL pipelines, notebooks, Spark SQL, and AI/ML experiments.\n"
    "Generate tests, investigate failures, optimize jobs, and document delivery assets.\n"
    "Provision and manage workspaces, clusters, catalogs, and governed agent flows.\n\n"
    "Result: faster build-test cycles and consistent engineering patterns across AI/ML, data engineering, and application development.",
    16,
)

prs.core_properties.title = "Codex on Oracle AI Data Platform"
prs.core_properties.subject = "Internal sales engineering enablement"
prs.save(OUTPUT)
print(OUTPUT)
