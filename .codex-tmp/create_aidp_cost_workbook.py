from datetime import datetime, timedelta, timezone
import sys

sys.path.insert(0, ".codex-tmp/xlsx_deps")

from openpyxl import Workbook, load_workbook
from openpyxl.chart import BarChart, Reference
from openpyxl.formatting.rule import ColorScaleRule
from openpyxl.styles import Alignment, Border, Font, PatternFill, Side
from openpyxl.utils import get_column_letter


OUTPUT = "reports/AIDP_Job_Cost_Breakdown_20260730.xlsx"
IST = timezone(timedelta(hours=5, minutes=30))


def ist(iso_utc):
    return datetime.fromisoformat(iso_utc).astimezone(IST).replace(tzinfo=None)


NAVY = "17365D"
BLUE = "2F75B5"
LIGHT_BLUE = "D9EAF7"
LIGHT_GREEN = "E2F0D9"
LIGHT_ORANGE = "FCE4D6"
LIGHT_GRAY = "E7E6E6"
WHITE = "FFFFFF"
THIN_GRAY = Side(style="thin", color="B7B7B7")


def title(ws, text, subtitle, last_col):
    ws.merge_cells(start_row=1, start_column=1, end_row=1, end_column=last_col)
    cell = ws.cell(1, 1, text)
    cell.fill = PatternFill("solid", fgColor=NAVY)
    cell.font = Font(color=WHITE, bold=True, size=16)
    cell.alignment = Alignment(vertical="center")
    ws.row_dimensions[1].height = 28
    ws.merge_cells(start_row=2, start_column=1, end_row=2, end_column=last_col)
    cell = ws.cell(2, 1, subtitle)
    cell.fill = PatternFill("solid", fgColor=LIGHT_BLUE)
    cell.font = Font(color=NAVY, italic=True, size=10)
    cell.alignment = Alignment(wrap_text=True, vertical="center")
    ws.row_dimensions[2].height = 31


def header(ws, row, columns):
    for col, value in enumerate(columns, 1):
        cell = ws.cell(row, col, value)
        cell.fill = PatternFill("solid", fgColor=BLUE)
        cell.font = Font(color=WHITE, bold=True)
        cell.alignment = Alignment(horizontal="center", vertical="center", wrap_text=True)
        cell.border = Border(bottom=THIN_GRAY)
    ws.row_dimensions[row].height = 32


def finish_table(ws, header_row, max_col, widths):
    ws.freeze_panes = f"A{header_row + 1}"
    ws.auto_filter.ref = f"A{header_row}:{get_column_letter(max_col)}{ws.max_row}"
    for row in ws.iter_rows(min_row=header_row + 1, max_row=ws.max_row, max_col=max_col):
        for cell in row:
            cell.border = Border(bottom=THIN_GRAY)
            cell.alignment = Alignment(vertical="top", wrap_text=True)
    for index, width in enumerate(widths, 1):
        ws.column_dimensions[get_column_letter(index)].width = width


wb = Workbook()
summary = wb.active
summary.title = "Job Summary"

summary_headers = [
    "Run ID", "Job Name", "Job Key", "Status", "Workflow Start (IST)",
    "Workflow End (IST)", "Wall-clock (min)", "Compute Start (IST)",
    "Compute End (IST)", "Observed Compute (min)", "Cluster(s)", "CPU Family",
    "Driver AIDPU/hr", "Observed Peak Workers", "Worker AIDPU/hr Each",
    "Peak AIDPU/hr", "Total AIDP Units", "Cost (USD)",
    "Full Wall-clock Cost (USD)", "Methodology Note",
]
title(
    summary,
    "AIDP Job Cost Summary",
    "Workload-attributed list cost based on observed Spark compute intervals. "
    "Pre-compute orchestration and post-run idle time are excluded.",
    len(summary_headers),
)
header(summary, 4, summary_headers)

summary_rows = [
    [
        "1cf65776-76f4-4510-88a8-02407be17498",
        "ai_tool_FL_Queries_Run_1785385800049_80184817",
        "2bb86120-a4e4-459a-8476-209c26506a31",
        "SUCCESS",
        ist("2026-07-30T04:30:00.049+00:00"),
        ist("2026-07-30T04:45:21.981+00:00"),
        15.3655333333,
        ist("2026-07-30T04:35:14.664+00:00"),
        ist("2026-07-30T04:45:21.981+00:00"),
        10.12195,
        "ai_tool_FL_queries_db\n(ai_tool_FL_queries_glue was not activated)",
        "AMD",
        230,
        1,
        182,
        412,
        69.5040566667,
        None,
        None,
        "One worker was requested; the glue-cluster task was skipped by a false IF/ELSE condition.",
    ],
    [
        "c50abebe-7100-4ebb-919a-8dace78ec204",
        "clone_Subhadip_Sigmoid_Txn_Budget_Monitoring_1785388920040_98187514",
        "c5b024e8-0767-47f0-982a-702bf301f3a5",
        "SUCCESS",
        ist("2026-07-30T05:22:00.040+00:00"),
        ist("2026-07-30T05:49:27.241+00:00"),
        27.45335,
        ist("2026-07-30T05:27:43.306+00:00"),
        ist("2026-07-30T05:49:27.241+00:00"),
        21.73225,
        "Subhadip_Sigmoid_Monitoring_cluster",
        "ARM",
        816,
        25,
        204,
        5916,
        2055.9011766667,
        None,
        None,
        "Driver-only startup and individual registration of all 25 workers were integrated separately.",
    ],
]

for row_index, values in enumerate(summary_rows, 5):
    for col_index, value in enumerate(values, 1):
        summary.cell(row_index, col_index, value)
    summary.cell(row_index, 18, f"=Q{row_index}*Assumptions!$B$9")
    summary.cell(row_index, 19, f"=P{row_index}*(G{row_index}/60)*Assumptions!$B$9")

for row in range(5, 7):
    for col in (5, 6, 8, 9):
        summary.cell(row, col).number_format = "dd-mmm-yyyy hh:mm:ss.000"
    for col in (7, 10):
        summary.cell(row, col).number_format = "0.000"
    for col in (13, 15, 16, 17):
        summary.cell(row, col).number_format = "#,##0.000"
    for col in (18, 19):
        summary.cell(row, col).number_format = '$0.0000'
    summary.cell(row, 4).fill = PatternFill("solid", fgColor=LIGHT_GREEN)

summary.conditional_formatting.add(
    "R5:R6",
    ColorScaleRule(
        start_type="min", start_color="E2F0D9",
        mid_type="percentile", mid_value=50, mid_color="FFF2CC",
        end_type="max", end_color="F8CBAD",
    ),
)
finish_table(
    summary, 4, len(summary_headers),
    [39, 48, 38, 12, 23, 23, 17, 23, 23, 19, 36, 12, 17, 20, 21, 17, 18, 15, 24, 52],
)
summary.sheet_view.showGridLines = False

chart = BarChart()
chart.type = "col"
chart.style = 10
chart.title = "Workload-attributed Cost by Job"
chart.y_axis.title = "USD"
chart.x_axis.title = "Job"
chart.height = 7
chart.width = 15
chart.add_data(Reference(summary, min_col=18, min_row=4, max_row=6), titles_from_data=True)
chart.set_categories(Reference(summary, min_col=2, min_row=5, max_row=6))
summary.add_chart(chart, "V4")


breakdown = wb.create_sheet("Interval Breakdown")
breakdown_headers = [
    "Run ID", "Job Name", "Cluster", "Interval", "Start (IST)", "End (IST)",
    "Duration (sec)", "Worker Count", "AIDPU/hr", "AIDP Units", "Cost (USD)",
    "Evidence / Notes",
]
title(
    breakdown,
    "Interval-by-Interval Cost Breakdown",
    "Cost = AIDP Units × $0.001. Variable worker-registration intervals use the exact "
    "integral of driver and worker active time.",
    len(breakdown_headers),
)
header(breakdown, 4, breakdown_headers)

interval_rows = [
    [
        "1cf65776-76f4-4510-88a8-02407be17498",
        "AI Tool FL Queries Run",
        "—",
        "Workflow orchestration before compute",
        ist("2026-07-30T04:30:00.049+00:00"),
        ist("2026-07-30T04:35:14.664+00:00"),
        314.615, 0, 0, 0,
        "No Spark driver activity observed.",
    ],
    [
        "1cf65776-76f4-4510-88a8-02407be17498",
        "AI Tool FL Queries Run",
        "ai_tool_FL_queries_db",
        "Observed compute: driver + one worker",
        ist("2026-07-30T04:35:14.664+00:00"),
        ist("2026-07-30T04:45:21.981+00:00"),
        607.317, 1, 412, 69.5040566667,
        "Driver startup observed; Spark requested one executor and no scale-out above one.",
    ],
    [
        "c50abebe-7100-4ebb-919a-8dace78ec204",
        "Sigmoid Transaction Budget Monitoring",
        "—",
        "Workflow orchestration before compute",
        ist("2026-07-30T05:22:00.040+00:00"),
        ist("2026-07-30T05:27:43.306+00:00"),
        343.266, 0, 0, 0,
        "No Spark driver activity observed.",
    ],
    [
        "c50abebe-7100-4ebb-919a-8dace78ec204",
        "Sigmoid Transaction Budget Monitoring",
        "Subhadip_Sigmoid_Monitoring_cluster",
        "Driver startup before first worker",
        ist("2026-07-30T05:27:43.306+00:00"),
        ist("2026-07-30T05:28:41.130+00:00"),
        57.824, 0, 816, 13.1067733333,
        "Driver log start to first executor registration.",
    ],
    [
        "c50abebe-7100-4ebb-919a-8dace78ec204",
        "Sigmoid Transaction Budget Monitoring",
        "Subhadip_Sigmoid_Monitoring_cluster",
        "Worker registration ramp",
        ist("2026-07-30T05:28:41.130+00:00"),
        ist("2026-07-30T05:28:52.072+00:00"),
        10.942, "1 → 25", "Variable", 13.0000133333,
        "Exact integral across 25 individual executor-registration timestamps.",
    ],
    [
        "c50abebe-7100-4ebb-919a-8dace78ec204",
        "Sigmoid Transaction Budget Monitoring",
        "Subhadip_Sigmoid_Monitoring_cluster",
        "Driver + all 25 workers",
        ist("2026-07-30T05:28:52.072+00:00"),
        ist("2026-07-30T05:49:27.241+00:00"),
        1235.169, 25, 5916, 2029.79439,
        "All 25 requested executors registered through workflow completion.",
    ],
]

for row_index, values in enumerate(interval_rows, 5):
    for col_index, value in enumerate(values[:10], 1):
        breakdown.cell(row_index, col_index, value)
    breakdown.cell(row_index, 11, f"=J{row_index}*Assumptions!$B$9")
    breakdown.cell(row_index, 12, values[10])
    for col in (5, 6):
        breakdown.cell(row_index, col).number_format = "dd-mmm-yyyy hh:mm:ss.000"
    breakdown.cell(row_index, 7).number_format = "#,##0.000"
    breakdown.cell(row_index, 9).number_format = "#,##0.000"
    breakdown.cell(row_index, 10).number_format = "#,##0.000000"
    breakdown.cell(row_index, 11).number_format = '$0.0000'
    if values[9] == 0:
        for col in range(1, 13):
            breakdown.cell(row_index, col).fill = PatternFill("solid", fgColor=LIGHT_GRAY)

finish_table(
    breakdown, 4, len(breakdown_headers),
    [39, 38, 39, 38, 23, 23, 17, 17, 16, 18, 15, 58],
)
breakdown.sheet_view.showGridLines = False


resources = wb.create_sheet("Resource Details")
resource_headers = [
    "Run ID", "Cluster ID", "Cluster Name", "Used by Run?", "CPU Family",
    "Role", "Shape", "OCPU / Node", "Memory GB / Node", "Configured Min Workers",
    "Configured Max Workers", "Observed Peak Workers", "AIDPU / Node / hr",
    "Observed Cluster AIDPU/hr", "Notes",
]
title(
    resources,
    "Cluster Resource Details",
    "Node rates include OCPU and memory. GPU pricing is not applicable to these clusters.",
    len(resource_headers),
)
header(resources, 4, resource_headers)
resource_rows = [
    [
        "1cf65776-76f4-4510-88a8-02407be17498",
        "5d76464e-e75a-44b7-b578-9504505709bf",
        "ai_tool_FL_queries_db", "Yes", "AMD", "Driver", "amd.generic",
        2, 32, 1, 40, 1, 230, 412,
        "Driver rate = 2×67 + 32×3.",
    ],
    [
        "1cf65776-76f4-4510-88a8-02407be17498",
        "5d76464e-e75a-44b7-b578-9504505709bf",
        "ai_tool_FL_queries_db", "Yes", "AMD", "Worker", "amd.generic",
        2, 16, 1, 40, 1, 182, 412,
        "One executor requested; no higher target observed.",
    ],
    [
        "1cf65776-76f4-4510-88a8-02407be17498",
        "d29421e4-0803-41cd-9eb1-b19f14cf29e8",
        "ai_tool_FL_queries_glue", "No", "AMD", "Driver", "amd.generic",
        2, 32, 1, 25, 0, 230, 0,
        "The only task on this cluster was gated by a false IF/ELSE outcome.",
    ],
    [
        "1cf65776-76f4-4510-88a8-02407be17498",
        "d29421e4-0803-41cd-9eb1-b19f14cf29e8",
        "ai_tool_FL_queries_glue", "No", "AMD", "Worker", "amd.generic",
        1, 16, 1, 25, 0, 115, 0,
        "No driver-log activity during the workflow.",
    ],
    [
        "c50abebe-7100-4ebb-919a-8dace78ec204",
        "96717b50-976d-4f6e-a8b7-846e27b82ec9",
        "Subhadip_Sigmoid_Monitoring_cluster", "Yes", "ARM", "Driver", "arm.generic",
        16, 128, 25, 25, 25, 816, 5916,
        "Driver rate = 16×27 + 128×3.",
    ],
    [
        "c50abebe-7100-4ebb-919a-8dace78ec204",
        "96717b50-976d-4f6e-a8b7-846e27b82ec9",
        "Subhadip_Sigmoid_Monitoring_cluster", "Yes", "ARM", "Worker", "arm.generic",
        4, 32, 25, 25, 25, 204, 5916,
        "All 25 workers registered; worker rate = 4×27 + 32×3.",
    ],
]
for row_index, values in enumerate(resource_rows, 5):
    for col_index, value in enumerate(values, 1):
        resources.cell(row_index, col_index, value)
    resources.cell(row_index, 4).fill = PatternFill(
        "solid", fgColor=LIGHT_GREEN if values[3] == "Yes" else LIGHT_ORANGE
    )
    for col in range(8, 15):
        resources.cell(row_index, col).number_format = "#,##0.000"
finish_table(
    resources, 4, len(resource_headers),
    [39, 39, 39, 15, 13, 13, 17, 15, 19, 23, 23, 22, 21, 25, 56],
)
resources.sheet_view.showGridLines = False


assumptions = wb.create_sheet("Assumptions")
title(
    assumptions,
    "Pricing and Methodology Assumptions",
    "Rates transcribed from “AIDP Cost Calculation Methodology”, version 1.0, dated 26 July 2026.",
    4,
)
header(assumptions, 3, ["Input", "Value", "Unit", "Application"])
assumption_rows = [
    ["AMD compute rate", 67, "AIDPU / OCPU-hour", "AMD generic CPU clusters"],
    ["ARM compute rate", 27, "AIDPU / OCPU-hour", "ARM generic CPU clusters"],
    ["Intel compute rate", 87, "AIDPU / OCPU-hour", "Not used by these runs"],
    ["Memory rate", 3, "AIDPU / GB-hour", "All CPU families"],
    ["NVIDIA GPU rate", 4110, "AIDPU / GPU-hour", "Not used by these runs"],
    ["AIDP Unit list price", 0.001, "USD / AIDPU", "Cost = AIDP Units × list price"],
]
for row_index, values in enumerate(assumption_rows, 4):
    for col_index, value in enumerate(values, 1):
        assumptions.cell(row_index, col_index, value)
assumptions["B9"].number_format = '$0.000'

notes_row = 12
assumptions.merge_cells(start_row=notes_row, start_column=1, end_row=notes_row, end_column=4)
assumptions.cell(notes_row, 1, "Calculation Notes")
assumptions.cell(notes_row, 1).fill = PatternFill("solid", fgColor=BLUE)
assumptions.cell(notes_row, 1).font = Font(color=WHITE, bold=True)
notes = [
    "Workload-attributed cost excludes time before the Spark driver starts and excludes idle auto-termination time after workflow completion.",
    "For the first run, one worker was requested and no scale-out above one was observed. Its active interval uses driver + one worker.",
    "For the second run, the driver-only interval and all 25 executor registration timestamps were integrated before the full-capacity interval.",
    "Concurrent notebook tasks sharing one cluster do not create separate additive cluster charges.",
    "Figures are list-price estimates. OCI Cost Management is the authoritative billing verification source and may reflect account-specific discounts or billing granularity.",
    "The methodology PDF’s worked example contains an arithmetic typo: 163.2 + 1,020 equals 1,183.2 AIDP Units.",
]
for index, note in enumerate(notes, notes_row + 1):
    assumptions.merge_cells(start_row=index, start_column=1, end_row=index, end_column=4)
    assumptions.cell(index, 1, f"• {note}")
    assumptions.cell(index, 1).alignment = Alignment(wrap_text=True, vertical="top")
    assumptions.cell(index, 1).border = Border(bottom=THIN_GRAY)
    assumptions.row_dimensions[index].height = 30
finish_table(assumptions, 3, 4, [36, 20, 27, 65])
assumptions.auto_filter.ref = f"A3:D9"
assumptions.sheet_view.showGridLines = False


for ws in wb.worksheets:
    ws.sheet_properties.pageSetUpPr.fitToPage = True
    ws.page_setup.fitToWidth = 1
    ws.page_setup.fitToHeight = 0
    ws.sheet_properties.outlinePr.summaryBelow = True

wb.calculation.fullCalcOnLoad = True
wb.calculation.forceFullCalc = True
wb.save(OUTPUT)

# Re-open as a structural validation that the XLSX package is sound.
validated = load_workbook(OUTPUT, data_only=False)
assert validated.sheetnames == [
    "Job Summary", "Interval Breakdown", "Resource Details", "Assumptions"
]
assert validated["Job Summary"]["R5"].value == "=Q5*Assumptions!$B$9"
print(OUTPUT)
