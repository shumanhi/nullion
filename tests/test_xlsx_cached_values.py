"""Previewers must read the same numeric result as a recalculated worksheet."""
from io import BytesIO
from tempfile import TemporaryDirectory
from pathlib import Path

from hypothesis import example, given, settings, strategies as st
from openpyxl import Workbook, load_workbook

from nullion.tools import ToolInvocation, _build_spreadsheet_create_handler, _spreadsheet_formula_cached_values


@given(budget=st.integers(-10000, 10000), values=st.lists(st.integers(-500, 500), min_size=1, max_size=12))
@example(budget=1000, values=[425, 310, 85])
def test_subtotal_and_forward_references(budget, values):
    sheet = Workbook().active
    sheet.append(["合計", "金額"])
    sheet.append([f"=SUM(B3:B{len(values)+2})", budget])
    for value in values:
        sheet.append([None, value])
    end = len(values)+3
    sheet.append([None, f"=SUM(B3:B{end-1})"])
    sheet.append([None, f"=$B$2-B{end}"])
    sheet["C1"] = f"=SUM(B{end}:B{end+1})"
    totals = _spreadsheet_formula_cached_values(sheet)
    assert totals == {"A2": sum(values), f"B{end}": sum(values), f"B{end+1}": budget-sum(values), "C1": budget}


@given(broken=st.sampled_from(["=1/0", "=A1", "=SUM(A1:A2)", "=B1", "=C1", "=UNKNOWN(A2)", "=SUM(Other!A1:A2)", "#REF!"]))
def test_unresolved_dependencies_are_omitted(broken):
    sheet = Workbook().active
    sheet.append([broken, "=A1+5", "=SUM(A1:A2)", "=SUM(A2,2)"])
    sheet["A2"] = 7
    assert _spreadsheet_formula_cached_values(sheet) == {"D1": 9}


@settings(max_examples=12, deadline=None)
@given(value=st.integers(-10000,10000), fmt=st.sampled_from(["$#,##0.00", "0.0%", "#,##0", None]))
def test_written_sheet_caches_and_formats_are_independent(value, fmt):
    with TemporaryDirectory() as temp:
        path = Path(temp)/"test.xlsx"
        args = {"output_path": str(path), "sheets": [
            {"sheet_name": name, "columns": ["金額"], "rows": [[n], ["=A2*2"], ["=A3+A2"]]}
            for name,n in (("甲",value),("乙",value+1))],
            "number_formats": [{"sheet_name":"乙","column":"金額","format_code":fmt}]}
        result = _build_spreadsheet_create_handler(Path(temp))(ToolInvocation("id","spreadsheet_create","user:admin",args))
        assert result.status == "completed", result.error
        wb = load_workbook(BytesIO(path.read_bytes()), data_only=True)
        for i, sheet in enumerate(wb):
            assert sheet["A4"].value == 3*(value+i)
            assert sheet["A4"].number_format == (fmt if i and fmt else "General")
            assert sheet["A1"].number_format == "General"


@given(label=st.sampled_from(["Budget 2025", "2025", "予算 2025", "€200", True]), amount=st.integers(-500,500))
@example(label="Budget 2025", amount=100)
def test_text_does_not_become_a_dependency_amount(label, amount):
    sheet = Workbook().active
    sheet.append([label, "=AVERAGE(A1:A1)", "=B1+3", "=A1+3"])
    sheet.append([amount, "=1E3", "=B2/2", "=2**8"])
    sheet.append(["=SUM(A1:A2)", "=a3-20", "=COUNT(A1:A2)"])
    assert _spreadsheet_formula_cached_values(sheet) == {
        "A3": amount, "B3": amount-20, "B2": 1000, "C2": 500, "C3": 1}
