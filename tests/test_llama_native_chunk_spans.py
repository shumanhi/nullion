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
