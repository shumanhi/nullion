"""A timetable from a PDF keeps its columns, so an empty cell never shifts the times."""
import pytest
from hypothesis import given, settings, strategies as st

from nullion.pdf_preview import extract_pdf_text


def _pdf(pages, after=''):
    objs=[]; kids=[]
    def add(b): objs.append(b); return len(objs)
    add(b''); add(b''); font=add(b'<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica >>')
    for size,cells in pages:
        s='BT /F1 %d Tf '%size+' '.join(f'1 0 0 1 {x:.1f} {y:.1f} Tm ({t}) Tj' for x,y,t in cells)+' ET '+after; s=s.encode()
        st=add(b'<< /Length %d >>\nstream\n'%len(s)+s+b'\nendstream')
        kids.append(add(b'<< /Type /Page /Parent 2 0 R /MediaBox [0 0 792 612] /Contents %d 0 R /Resources << /Font << /F1 %d 0 R >> >> >>'%(st,font)))
    objs[0]=b'<< /Type /Catalog /Pages 2 0 R >>'; objs[1]=b'<< /Type /Pages /Count %d /Kids [%s] >>'%(len(kids),b' '.join(b'%d 0 R'%k for k in kids))
    out=b'%PDF-1.4\n'; at=[]
    for i,o in enumerate(objs,1): at.append(len(out)); out+=b'%d 0 obj\n'%i+o+b'\nendobj\n'
    x=len(out); out+=b'xref\n0 %d\n0000000000 65535 f \n'%(len(objs)+1)+b''.join(b'%010d 00000 n \n'%a for a in at)+b'trailer << /Size %d /Root 1 0 R >>\nstartxref\n%d\n%%%%EOF'%(len(objs)+1,x)
    return out
def _timetable():
    cols=[(5,35),(6,14),(6,21),(6,46),(6,50),(7,19),(7,23),(7,39),(7,45),(8,13),(8,38),(8,59),(9,14),(9,35)]
    gap={0,2,4,6,8,9,11,12}
    rows=[('0','Harbor Central',0,()),('4','Mill Street',11,{1,4,6}),('23','Irvine',45,{0,3,5,9}),('50','Garland',75,gap),('74','Poplar',100,gap)]
    cells=[(40,560,'WEEKDAYS TO POPLAR'),(40,540,'MILES')]+[(158+i*22,540,str(700+i*2)) for i in range(len(cols))]; y=540
    for m,n,add,skip in rows:
        y-=9; cells+=[(40,y,m),(58,y,n)]
        for i,(h,mi) in enumerate(cols):
            if i in skip: continue
            t=h*60+mi+add; cells.append((157+i*22,y,f'{t//60} {t%60:02d}'))
    return cells


def test_a_train_that_skips_a_stop_leaves_a_dash():
    text, pages, truncated = extract_pdf_text(_pdf([(7, _timetable())]))
    rows = {line.split("|")[0]: line.split("|")[1:] for line in text.splitlines() if "|" in line}

    assert (pages, truncated) == (1, False)
    leaves, arrives = rows["0 Harbor Central"], rows["50 Garland"]
    assert len(leaves) == len(arrives) == 14
    assert [pair for pair in zip(leaves, arrives) if pair[1] != "-"] == [
        ("6 14", "7 29"), ("6 46", "8 01"), ("7 19", "8 34"), ("7 39", "8 54"), ("8 38", "9 53"), ("9 35", "10 50")]


def test_hidden_letters_under_a_table_are_never_mixed_into_its_times():
    hidden = [(x + 1, y + 1, "9 99") for x, y, text in _timetable() if " " in text and text[0].isdigit()]
    text, _, _ = extract_pdf_text(_pdf([(7, _timetable() + hidden)]))

    assert "|" not in text
    assert "could not be read" in text.splitlines()[0]


def test_one_covered_row_does_not_cost_the_rest_of_the_table():
    cells = _timetable()
    height = next(y for _, y, text in cells if text == "Harbor Central")
    text, _, _ = extract_pdf_text(_pdf([(7, cells + [(x + 1, y + 1, "9 99") for x, y, t in cells
                                                     if y == height and " " in t and t[0].isdigit()])]))

    lines = text.splitlines()
    assert sum("could not be read" in line for line in lines) == 1
    assert "9 99" not in text and "50 Garland|-|7 29" in text


def test_other_text_stays_as_it_was_read():
    plain = [(40, 500, "Plain page with 3 lines."), (40, 486, "Rooms 1, 2, 3, 4, 5 and 6 are open."),
             (40, 472, "Rooms 7, 8, 9, 10, 11 and 12 are closed.")]
    spans = []
    text, _, _ = extract_pdf_text(_pdf([(10, plain), (7, _timetable())]), page_spans=spans)

    first = text[spans[0][1]:spans[0][2]]
    assert first.splitlines() == [line for *_, line in plain]
    assert text[spans[1][1]:spans[1][2]].startswith("WEEKDAYS TO POPLAR")


def test_text_that_the_page_cuts_off_is_never_read():
    shown = _timetable()
    other = [(x, y + 2, "9 99" if text[0].isdigit() else text) for x, y, text in shown]
    page = _pdf([(7, shown)])
    letters = " ".join(f"1 0 0 1 {x:.1f} {y:.1f} Tm ({text}) Tj" for x, y, text in other)
    # The other page stands behind a frame of ten points in the corner.
    with_hidden = _pdf([(7, shown)], after=f"q 0 0 10 10 re W n BT /F1 7 Tf {letters} ET Q")

    assert extract_pdf_text(with_hidden)[0] == extract_pdf_text(page)[0]


def test_two_times_in_one_column_are_divided():
    from nullion.pdf_tables import _shared_columns

    def word(text, left):
        return {"text": text, "x0": left, "x1": left + 10}

    rows = [{1: [word("8 38", 100), word("8 59", 120)]}, {1: [word("9 52", 101)]}, {1: [word("PEAK", 105)]}]
    assert _shared_columns(rows) == {1: [115.5]}
    assert _shared_columns(rows[1:]) == {}


def test_a_price_list_keeps_each_price_beside_its_own_row():
    rows = [("Single ride", "$2.10", "$1.50"), ("Day pass", "$8.40", "$6.00"), ("Week pass", "$31.00", "$24.00"),
            ("Month pass", "$96.00", "$75.00"), ("Child", "$1.05", "$0.75")]
    cells = [(x, 500 - 14 * at, text) for at, row in enumerate(rows) for x, text in zip((40, 200, 300), row)]
    text, _, _ = extract_pdf_text(_pdf([(10, cells)]))

    assert text.splitlines() == ["|".join(row) for row in rows]


def _rows(text):
    return [line.split("|") for line in text.splitlines() if "|" in line]


def _along(x, y, text):
    """A note that runs up along a column."""
    return f"BT /F1 6 Tf 0 1 -1 0 {x:.1f} {y:.1f} Tm ({text}) Tj ET"


def _two_timetables(space=30):
    """One timetable above the other on a page, with one station and other trains."""
    cells = []
    for top, hours in ((560, range(1, 7)), (320, range(7, 13))):
        for row, name, minute in ((0, "Harbor Central", 5), (1, "Mill Street", 15), (2, "Irvine", 25), (10, "Poplar", 45)):
            cells += [(40, top - 9 * row, name)] + [(160 + space * at, top - 9 * row, f"{hour} {minute:02d}") for at, hour in enumerate(hours)]
    return cells


@given(upper=st.integers(0, 5), lower=st.integers(0, 5))
@settings(max_examples=20, deadline=None)
def test_a_note_belongs_to_the_timetable_it_runs_along(upper, lower):
    _notes_stay_with_their_timetable(upper, lower)


def test_two_notes_in_one_column_are_not_one_note():
    _notes_stay_with_their_timetable(1, 1)


def _notes_stay_with_their_timetable(upper, lower):
    notes = [_along(166 + 30 * upper, 477, "NUR FREITAGS"), _along(166 + 30 * lower, 237, "STOPS AT 7 22")]
    rows = _rows(extract_pdf_text(_pdf([(7, _two_timetables())], after=" ".join(notes)))[0])

    told = {note: at for at, row in enumerate(rows) for note in ("NUR FREITAGS", "STOPS AT 7 22") if note in row}
    leaves = [at for at, row in enumerate(rows) if "Harbor Central" in row]
    assert len(leaves) == 2 and leaves[0] < told["NUR FREITAGS"] < leaves[1] < told["STOPS AT 7 22"]
    for note, start, hour in (("NUR FREITAGS", leaves[0], 1 + upper), ("STOPS AT 7 22", leaves[1], 7 + lower)):
        assert rows[start][rows[told[note]].index(note)] == f"{hour} 05"


PIECES = [("WILL", "NOT", "OPERATE"), ("NUR", "NICHT", "SONNTAGS")]


def _drawn_notes(pieces, *, gap=5.0, aside=0.0, lines=False, beside=0.0, first=477):
    """The notes in a table whose one note is drawn in pieces, with a gap along or beside, and the order of drawing reversed."""
    at, drawn = first, []
    for number, piece in enumerate(pieces):
        drawn.insert(0, _along(196 + (beside if lines else aside) * number, at, piece))
        at += 0 if lines else 4.6 * len(piece) + gap
    rows = _rows(extract_pdf_text(_pdf([(7, _two_timetables())], after=" ".join([*drawn, _along(196, 237, "STOPS")])))[0])
    return [cell for row in rows if not any(map(str.isdigit, "".join(row))) for cell in row if cell != "-"]


@pytest.mark.parametrize("pieces", PIECES)
def test_a_note_drawn_in_pieces_stays_one_note(pieces):
    assert _drawn_notes(pieces) == [" ".join(pieces), "STOPS"]
    assert _drawn_notes(pieces, lines=True, beside=7.0) == [" ".join(pieces), "STOPS"]


@pytest.mark.parametrize("pieces", PIECES)
@pytest.mark.parametrize("how", [{"gap": 25.0}, {"aside": 3.5}, {"lines": True, "beside": 10.0}])
def test_a_note_that_cannot_be_put_together_for_certain_is_called_unclear(pieces, how):
    from nullion.pdf_tables import UNCLEAR_NOTE

    assert list(dict.fromkeys(_drawn_notes(pieces[-2:], **how))) == [UNCLEAR_NOTE, "STOPS"]


def _never_half_a_note(pieces, gap, aside):
    from nullion.pdf_tables import UNCLEAR_NOTE

    # A gap of one point is too narrow for a space, but every letter is there and in order.
    shown = _drawn_notes(pieces, gap=gap, aside=aside)[:-1]
    assert shown == [UNCLEAR_NOTE] or [note.replace(" ", "") for note in shown] == ["".join(pieces)]


@given(pieces=st.sampled_from(PIECES), gap=st.floats(1, 14), aside=st.floats(-5, 5))
@settings(max_examples=60, deadline=None)
def test_half_of_a_note_is_never_shown(pieces, gap, aside):
    _never_half_a_note(pieces, gap, aside)


def test_a_note_that_the_edge_of_the_table_cuts_is_unclear():
    from nullion.pdf_tables import UNCLEAR_NOTE, _notes

    def upright(top, bottom, text):
        return {"x0": 100, "x1": 106, "top": top, "bottom": bottom, "text": text}

    note, column = upright(200, 240, "OPERATE"), lambda word: 3
    assert _notes([note], [upright(242, 247, "T")], column)[0][1][3][0]["text"] == UNCLEAR_NOTE
    assert _notes([note], [upright(400, 405, "T")], column)[0][1][3][0]["text"] == "OPERATE"


def test_a_wide_number_on_the_edge_of_a_column_stays_under_its_own_train():
    from nullion.pdf_tables import _cells

    def number(end, wide, text):
        return {"x0": end - wide, "x1": end, "text": text, "upright": True}

    # The edge between the two columns lies at 567, a guess. The wide 11 37 reaches just over it to the left.
    rows = [[number(552, 9, "9 22"), number(573, 9, "9 47")], [number(552, 9, "9 32"), number(573, 13, "R 9 58")],
            [number(573, 12.5, "11 37")]]
    cells = _cells(rows, lambda word: int((word["x0"] + word["x1"]) / 2 > 567))

    assert [[word["text"] for word in row.get(1, ())] for row in cells] == [["9 47"], ["R 9 58"], ["11 37"]]
    assert [[word["text"] for word in row.get(0, ())] for row in cells] == [["9 22"], ["9 32"], []]


@given(st.lists(st.lists(st.sampled_from(range(5)), unique=True, max_size=5), min_size=1, max_size=6), st.integers(0, 9))
def test_every_word_is_kept_once_in_its_row(rows, edge):
    from nullion.pdf_tables import _cells

    rows = [[{"x0": 20 * at, "x1": 20 * at + 9, "text": f"{at} {number}0", "upright": True} for at in row] for number, row in enumerate(rows)]
    cells = _cells(rows, lambda word: int((word["x0"] + edge) // 20))

    assert [sorted(id(word) for found in row.values() for word in found) for row in cells] == [sorted(map(id, row)) for row in rows]
    assert all(len(found) == 1 for row in cells for found in row.values())
