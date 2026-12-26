import pytest

from nullion.llama_research import native_chunk_spans


@pytest.mark.parametrize("source", ["同じ文章。\n  " * 100, "x" * 1000, "line\n" + "\n" * 500])
def test_chunks_preserve_original_offsets_and_whitespace(source):
    spans = list(native_chunk_spans(source, 120))
    assert "".join(chunk for _, chunk in spans) == source
    for offset, chunk in spans:
        assert len(chunk) <= 120
        assert source[offset:offset + len(chunk)] == chunk


def test_focused_passages_preserve_native_offsets_and_ignore_empty_vocabulary():
    from nullion.llama_research import llama_text_windows

    text = "🌈!" * 900
    windows = llama_text_windows(text, "/text", budget=650, focus_terms={"horario"}, prefer_focus=True)
    assert windows and all(text[row["offset"]:row["offset"] + row["length"]] == row["value"] for row in windows)

    text = "Entrada general sin restricciones. " * 45 + " La biblioteca abre a las nueve."
    windows = llama_text_windows(text, "/text", budget=850, focus_terms={"biblioteca"}, prefer_focus=True)
    assert any("La biblioteca abre a las nueve." in row["value"] for row in windows)
    assert all(text[row["offset"]:row["offset"] + row["length"]] == row["value"] for row in windows)


@pytest.mark.parametrize('budget', [1100, 1300, 1600])
def test_pinned_lead_does_not_discard_the_rest_of_a_ranked_node(budget):
    import json
    from nullion.llama_research import llama_text_windows

    text = ('Inicio\nMenú\n' + 'La panadería ofrece productos de temporada. ' * 7
            + '\n\nSedes\nAvenida del Sol 123\n' + 'Horario y atención al público.\n' * 4
            + 'Sucursal del Puerto\nCalle del Faro 24\n' + 'Transporte local. ' * 6)
    windows = llama_text_windows(text, '/documents/0/text', budget=budget, anchor_offset=0,
                                 whole_text_limit=0, anchor_context=True, focus_terms={'faro'})
    assert windows[0]['offset'] == 0
    assert any('Calle del Faro 24' in row['value'] for row in windows)
    assert all(text[row['offset']:row['offset']+row['length']] == row['value'] for row in windows)
    assert all(a['offset'] + a['length'] <= b['offset'] for a, b in zip(windows, windows[1:]))
    assert len(json.dumps(windows, ensure_ascii=False)) <= budget


@pytest.mark.parametrize('budget', [1100, 1500, 2500, 4500])
def test_ranked_address_survives_pinned_lead_and_competing_passages(budget):
    import json
    from nullion.llama_research import llama_text_windows

    lead = 'Inicio\nMenú\n' + 'La panadería ofrece productos de temporada. ' * 9
    text = (lead + '\n\nSedes\nSucursal Norte\nAvenida del Sol 123\n'
            + 'Horario y atención al público.\n' * 4
            + 'Sucursal del Puerto\nCalle del Faro 24\n' + 'Transporte local. ' * 6
            + '\nOtras sedes y opciones de menú. ' * 100)
    windows = llama_text_windows(text, '/documents/0/text', budget=budget, anchor_offset=0,
                                 anchor_context=True, focus_terms={'calle', 'faro', 'puerto', 'sedes', 'menú'})
    assert windows[0]['offset'] == 0
    assert any('Calle del Faro 24' in row['value'] for row in windows)
    assert all(text[row['offset']:row['offset'] + row['length']] == row['value'] for row in windows)
    assert all(a['offset'] + a['length'] <= b['offset'] for a, b in zip(windows, windows[1:]))
    assert len(json.dumps(windows, ensure_ascii=False)) <= budget


def test_pinned_heading_uses_body_baseline_after_long_navigation():
    from nullion.llama_research import llama_text_windows

    nav = 'Menú de navegación. ' * 300
    text = nav + 'Galería\nEntrada principal\n' + 'Apertura al público. ' * 100 + 'Fin de página.'
    windows = llama_text_windows(text, '/text', budget=1500, anchor_offset=len(nav), anchor_context=True)
    assert windows[0]['offset'] == len(nav)
    assert 'Apertura al público' in windows[1]['value']
    assert windows[1]['offset'] < len(nav) + 600


@pytest.mark.parametrize('budget', [1100, 1500, 2500, 4500])
def test_short_heading_does_not_use_up_room_for_adjacent_unranked_details(budget):
    import json
    from nullion.llama_research import llama_text_windows

    text = ('Galería\n' + 'Programación y visitas\n' * 6 + '\n'
            + 'Una exposición de pintura y escultura contemporánea. ' * 8
            + '\n' + 'Una visita al museo. ' * 8 + '\n\nPuerta sur\nCalle del Puerto 85\n\n'
            + 'Información general y actividades. ' * 105)
    windows = llama_text_windows(text, '/documents/0/text', budget=budget, anchor_offset=0,
                                 anchor_context=True, focus_terms={'exposición', 'pintura'})
    assert any('Calle del Puerto 85' in row['value'] for row in windows)
    assert all(text[row['offset']:row['offset']+row['length']] == row['value'] for row in windows)
    assert all(a['offset'] + a['length'] <= b['offset'] for a, b in zip(windows, windows[1:]))
    assert len(json.dumps(windows, ensure_ascii=False)) <= budget


@pytest.mark.parametrize('filler', ['次の展示のご案内。' * 210, 'Exposition suivante. ' * 120])
def test_long_source_line_preserves_late_sentence_and_exact_boundary(filler):
    from nullion.llama_research import containing_source_sentence

    claim = '北の展示は金曜日に開幕します。'
    line = filler + claim + '別の会場は土曜日です。'
    offset = line.index('金曜日')
    assert containing_source_sentence(line, offset, 3) == (len(filler), claim)
    assert containing_source_sentence(line, offset, line.index('土曜日') - offset + 3) is None
