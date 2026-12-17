"""LlamaIndex passage preparation over native source receipts."""
from functools import lru_cache
import json
from pathlib import PurePath
import re

from nullion.redaction import redact_text, redact_value


@lru_cache(maxsize=32)
def _passage_splitter(chunk_size, *, sentences, json_string=False):
    from llama_index.core.node_parser import SentenceSplitter, TokenTextSplitter

    tokenizer = (lambda value: list(json.dumps(value, ensure_ascii=False)[1:-1])) if json_string else list
    options = {'chunk_size': chunk_size, 'chunk_overlap': 0, 'tokenizer': tokenizer}
    return SentenceSplitter(**options) if sentences else TokenTextSplitter(**options, keep_whitespaces=True)


def native_chunk_spans(text, limit, *, json_string=False):
    """Yield bounded LlamaIndex chunks with their original character offsets."""
    if not text:
        return
    if (len(json.dumps(text, ensure_ascii=False)) - 2 if json_string else len(text)) <= limit:
        yield 0, text
        return
    chunks = _passage_splitter(limit, sentences=False, json_string=json_string).split_text(text)
    if "".join(chunks) != text or any(len(chunk) > limit for chunk in chunks):
        raise ValueError("LlamaIndex chunks do not match the captured text")
    offset = 0
    for chunk in chunks:
        yield offset, chunk
        offset += len(chunk)


def distributed_source_excerpt(text: str, limit: int) -> str:
    """Sample exact chunks across a long captured page under a character limit."""
    if len(text) <= limit:
        return text
    if limit < 300:
        return next(native_chunk_spans(text, max(1, limit)))[1] if limit > 0 else ""
    section_count = 6
    section_size = (limit - section_count * 48) // section_count
    chunks = [chunk for _, chunk in native_chunk_spans(text, section_size)]
    return "\n\n".join(
        f"[rendered page section {index + 1}/{section_count}]\n"
        + chunks[round(index * (len(chunks) - 1) / (section_count - 1))]
        for index in range(section_count)
    )


@lru_cache(maxsize=1)
def _sentence_splitter():
    from llama_index.core.node_parser.text.utils import split_by_regex, split_by_sentence_tokenizer

    split_sentences = split_by_sentence_tokenizer()
    split_punctuation = split_by_regex(r'[^。！？]+[。！？]*|[。！？]+')

    def split(text):
        return [sentence for span in split_sentences(text) for sentence in split_punctuation(span)]

    return split


@lru_cache(maxsize=1)
def _sentence_window_parser():
    from llama_index.core.node_parser import SentenceWindowNodeParser

    return SentenceWindowNodeParser.from_defaults(sentence_splitter=_sentence_splitter(), window_size=2,
                                                   include_metadata=False, include_prev_next_rel=False)


def native_sentence_spans(line):
    """Split the captured line locally, independent of the writer's window size."""
    try:
        sentences = _sentence_splitter()(line)
    except (ImportError, ValueError, RuntimeError):
        return
    cursor = 0
    sentence_start = None
    open_group = []
    closing = {'(': ')', '（': '）'}
    for sentence in sentences:
        position = line.find(sentence, cursor)
        if position < 0:
            break
        if sentence_start is None:
            sentence_start = position
        cursor = position + len(sentence)
        for char in sentence:
            if char in closing:
                open_group.append(closing[char])
            elif open_group and char == open_group[-1]:
                open_group.pop()
        # An abbreviation inside an inline parenthesis can look like the end
        # of a sentence. Keep the quoted source intact through the group.
        if not open_group:
            yield sentence_start, line[sentence_start:cursor]
            sentence_start = None


def containing_source_sentence(text, offset, length, *, soft_breaks=False):
    """Locate one native sentence that contains the exact cited range."""
    boundary = '\n\n' if soft_breaks else '\n'
    previous = text.rfind(boundary, 0, offset)
    line_start = previous + len(boundary) if previous >= 0 else 0
    line_end = text.find(boundary, offset)
    if line_end < 0:
        line_end = len(text)
    if offset + length > line_end:
        return None
    start = offset - line_start
    end = start + length
    block = text[line_start:line_end]
    # Preserve native offsets through the splitter and return the exact quote.
    for position, sentence in native_sentence_spans(block.replace('\n', ' ')):
        if position > start:
            break
        if end <= position + len(sentence):
            return line_start + position, block[position:position + len(sentence)]
    return None


def _markdown_evidence_label(value):
    return re.sub(r'([\\\[\]#<>])', r'\\\1', ' '.join(value.split()))


def llama_markdown_link_sections(title, links):
    """Read a native link inventory with LlamaIndex while retaining its original references."""
    from llama_index.core import Document
    from llama_index.core.node_parser import MarkdownNodeParser

    if not links or any(not link.get('evidence_ref') or any(char in link['url'] for char in '<>\r\n')
                        for link in links):
        return ()
    lines = [f"## {_markdown_evidence_label(title)}"]
    for link in links:
        label = _markdown_evidence_label(link.get('label') or 'Link')
        reference = f"URL evidence {link['evidence_ref']}"
        if identity := link.get('label_evidence_ref'):
            reference += f", label evidence {identity}"
        lines.append(f"- [{label}](<{link['url']}>) ({reference})")
    parser = MarkdownNodeParser(include_prev_next_rel=False)
    return tuple(node.text for node in parser.get_nodes_from_documents([Document(text='\n'.join(lines))]))


def _complete_lead_passages(text, heading_offset, limit):
    """Yield an exact complete sentence from each substantive line after the heading."""
    heading_end = text.find('\n', heading_offset)
    if heading_end < 0:
        return
    start = heading_end + 1
    end = min(len(text), start + limit)
    for line in text[start:end].splitlines(keepends=True):
        for offset, sentence in native_sentence_spans(line):
            quote = sentence.rstrip()
            if quote.endswith(('.', '!', '?', '。', '！', '？')) and len(quote) >= 24:
                yield start + offset, quote
                break
        start += len(line)


def _rank_evidence(texts, focus_terms, *, matches_only=False):
    """Stable BM25S order. Unrankable evidence keeps its source order."""
    from nullion.research_ranking import research_text_scores

    positions = range(len(texts))
    scores = research_text_scores(texts, ' '.join(sorted(focus_terms))) if focus_terms and (len(texts) > 1 or matches_only and texts) else None
    if scores is None:
        return () if matches_only else positions
    if matches_only:
        positions = (i for i in positions if scores[i] > 0)
    return sorted(positions, key=scores.__getitem__, reverse=True)


def llama_text_windows(text, pointer, *, budget, whole_text_limit=1500, on_projected=None, markdown=False,
                       focus_terms=(), anchor_offset=None, prefer_focus=False, anchor_context=False,
                       anchor_span=None, ranked_spans=(), browser_text=False, covered_span=None):
    """Select LlamaIndex passages and map them to exact native source offsets."""
    if not text.strip() or redact_text(text) != text:
        return []

    from llama_index.core import Document
    from llama_index.core.schema import NodeRelationship, TextNode

    source = Document(text=text, id_=pointer)
    source_info = source.as_related_node_info()

    def window(offset, passage):
        return TextNode(text=passage, start_char_idx=offset, end_char_idx=offset + len(passage),
                        relationships={NodeRelationship.SOURCE: source_info})

    def serialize(node):
        return {'json_pointer': node.source_node.node_id, 'offset': node.start_char_idx,
                'length': node.end_char_idx - node.start_char_idx,
                'value': node.text, 'available_chars': len(text)}

    def serialized_size(nodes):
        return len(json.dumps([serialize(node) for node in nodes], ensure_ascii=False))

    if covered_span is None and len(text) <= whole_text_limit:
        whole = [window(0, text)]
        if serialized_size(whole) <= budget:
            if on_projected is not None:
                on_projected()
            return [serialize(node) for node in whole]
    overhead = serialized_size([window(len(text), '')])
    count = max(1, min(2 if anchor_context else 3, budget // (overhead + 100)))
    chunk_size = min(500, budget // count - overhead)
    if chunk_size < 1:
        return []

    sentence_window = None
    companion_window = None
    if anchor_span is not None:
        start, end = anchor_span
        candidate = window(start, text[start:end])
        if serialized_size([candidate]) <= budget:
            sentence_window = candidate
    if anchor_context and anchor_offset is not None and sentence_window is None:
        # The observed detail heading is followed by native labels and
        # standalone values that may have no sentence terminator.
        end = text.rfind('\n', anchor_offset, anchor_offset + chunk_size + 1)
        if end > anchor_offset:
            candidate = window(anchor_offset, text[anchor_offset:end].rstrip())
            if serialized_size([candidate]) <= budget:
                sentence_window = candidate
    if anchor_offset is not None and sentence_window is None:
        leads = _complete_lead_passages(text, anchor_offset, whole_text_limit)
        if lead := next(leads, None):
            start, sentence = lead
            lead_window = window(start, sentence)
            heading_window = window(anchor_offset, text[anchor_offset:start + len(sentence)])
            if count > 1 and (companion := next(leads, None)):
                next_start, next_sentence = companion
                candidate = window(next_start, next_sentence)
                if serialized_size([lead_window, candidate]) <= budget:
                    companion_window = candidate
            companion_windows = [companion_window] if companion_window is not None else []
            candidate = (heading_window if serialized_size([heading_window, *companion_windows]) <= budget
                         else lead_window)
            if serialized_size([candidate]) <= budget:
                sentence_window = candidate
    if anchor_offset is not None and sentence_window is None:
        from llama_index.core import PromptTemplate
        from llama_index.core.indices.prompt_helper import PromptHelper

        parser = _sentence_window_parser()
        # LlamaIndex picks neighboring sentences and packs them into the
        # available prompt space. Cite the matching slice of the native text.
        excerpt = text[anchor_offset:anchor_offset + whole_text_limit]
        try:
            nodes = parser.get_nodes_from_documents([Document(text=excerpt)])
            ends = [node.end_char_idx for node in nodes[:parser.window_size + 1]
                    if node.start_char_idx is not None and node.end_char_idx is not None
                    and excerpt[node.start_char_idx:node.end_char_idx] == node.text]
            if ends:
                helper = PromptHelper(context_window=budget - overhead - 2, num_output=0,
                                      chunk_overlap_ratio=0, tokenizer=list)
                packed = helper.repack(PromptTemplate('{context_str}'), [excerpt[:ends[-1]]], padding=0)
                if packed and excerpt.lstrip().startswith(packed[0]):
                    packed_length = excerpt.index(packed[0]) + len(packed[0].rstrip())
                    for end in reversed(ends):
                        candidate = window(anchor_offset, excerpt[:end].rstrip())
                        if len(candidate.text) <= packed_length and serialized_size([candidate]) <= budget:
                            sentence_window = candidate
                            break
        except (ValueError, TypeError, RuntimeError):
            pass

    methods = ('markdown', 'sentences', 'tokens') if markdown else ('sentences', 'tokens')
    # The metadata-aware sentence splitter warns on windows below 50 tokens.
    # Use the existing exact token splitter for the remaining small space.
    if len(text) > 100_000 or chunk_size < 50:
        methods = ('tokens',)
    parts = ((0, text[:anchor_offset]), (anchor_offset, text[anchor_offset:])) if anchor_offset else ((0, text),)
    # Split at the pinned boundary before ranking. Otherwise a high-scoring
    # node that starts inside the lead is discarded along with its unseen tail.
    if sentence_window and anchor_context and not prefer_focus and not markdown:
        end = (companion_window or sentence_window).end_char_idx
        covered_span = sentence_window.start_char_idx, end
    if covered_span:
        start, end = covered_span
        parts = ((0, text[:start]), (end, text[end:]))
    for method in methods:
        try:
            if method == 'tokens':
                spans = [window(base + offset, chunk) for base, part in parts
                         for offset, chunk in native_chunk_spans(part, chunk_size)]
            elif method == 'markdown':
                from llama_index.core.node_parser import MarkdownNodeParser

                splitter = _passage_splitter(chunk_size, sentences=True)
                sections = MarkdownNodeParser().get_nodes_from_documents([source])
                spans = []
                end = 0
                for section in sections:
                    for chunk in splitter.split_text(section.text):
                        offset = text.find(chunk, end)
                        if offset < 0:
                            raise ValueError('Markdown text does not match the captured source')
                        spans.append(window(offset, chunk))
                        end = offset + len(chunk)
            else:
                splitter = _passage_splitter(chunk_size, sentences=True)
                spans = []
                for base, part in parts:
                    if not part.strip():
                        continue
                    parsed = splitter.get_nodes_from_documents([source if part == text else Document(text=part)])
                    for node in parsed:
                        start, end = node.start_char_idx, node.end_char_idx
                        if start is None or end is None or part[start:end] != node.text:
                            raise ValueError('Sentence node does not match the captured source')
                        spans.append(window(base + start, node.text))
        except Exception:
            continue
        if spans:
            selected = []
            focused = tuple(window(left, text[left:right]) for left, right in ranked_spans
                            if right - left + overhead <= budget)
            if focus_terms and not focused:
                # Rank exact browser paragraphs and surrounding LlamaIndex
                # windows together, once. Overlapping choices share offsets.
                choices = list(spans)
                if browser_text:
                    from nullion.plugins.browser_plugin.browser_research import passage_spans

                    choices.extend(window(left, text[left:right]) for left, right in passage_spans(text)
                                   if right - left <= chunk_size)
                ranked = _rank_evidence([node.text for node in choices], focus_terms, matches_only=True)
                focused = tuple(choices[position] for position in ranked)
            anchored = sentence_window
            if anchored is None and anchor_offset is not None:
                anchored = next((node for node in spans if node.start_char_idx >= anchor_offset), None)
            if anchored is not None and sentence_window is None:
                # Preserve a complete nearby line when the splitter ends a
                # passage just before its newline, such as part of a date.
                offset, end = anchored.start_char_idx, anchored.end_char_idx
                if (line_end := text.find('\n', end, end + chunk_size // 2)) > end:
                    completed_line = window(offset, text[offset:line_end])
                    if serialized_size([completed_line]) <= budget:
                        anchored = completed_line
            lead = tuple(row for row in (anchored, companion_window) if row is not None)
            # Navigation can still supply a ranked match. Choose spare
            # passages from the body, including its own midpoint.
            start = anchor_offset if lead and anchor_context and anchor_offset else 0
            body = [node for node in spans if node.start_char_idx >= start]
            baseline = ()
            if body:
                midpoint = (start + len(text)) // 2
                central = min(body, key=lambda node: max(node.start_char_idx - midpoint,
                              midpoint - node.end_char_idx, 0))
                baseline = (central, body[0], body[-1]) if count == 1 else (body[0], central, body[-1])
            # A pinned heading can be much shorter than a full passage.
            # Use the remaining allocation for adjacent body nodes.
            if anchor_context and lead:
                baseline = body
            candidates = (*focused, *lead, *baseline) if prefer_focus else (*lead, *focused, *baseline)
            available = budget
            for passage in candidates:
                if available <= 0 or (not anchor_context and len(selected) >= max(count, len(focused))):
                    break
                if any(node.start_char_idx < passage.end_char_idx and passage.start_char_idx < node.end_char_idx
                       for node in selected):
                    continue
                cost = serialized_size([passage])
                if cost <= available:
                    selected.append(passage)
                    available -= cost
                elif anchor_context and selected and passage.start_char_idx >= selected[-1].end_char_idx:
                    # Keep contiguous source lines together when the next
                    # full node would exceed the serialized request size.
                    prev = selected[-1]
                    if passage.start_char_idx - prev.end_char_idx >= available:
                        continue
                    if text[prev.end_char_idx:passage.start_char_idx].strip():
                        continue
                    end = text.rfind('\n', passage.start_char_idx, prev.end_char_idx + available)
                    if end > passage.start_char_idx:
                        joined = window(prev.start_char_idx, text[prev.start_char_idx:end])
                        if serialized_size([*selected[:-1], joined]) <= budget:
                            selected[-1] = joined
                            break
            if selected:
                if on_projected is not None:
                    on_projected()
                return [serialize(node) for node in sorted(selected, key=lambda node: node.start_char_idx)]
    # An unchanged complete field can still be carried without any splitting.
    if sentence_window:
        if on_projected is not None:
            on_projected()
        return [serialize(sentence_window)]
    return []



def select_source_sections(source_url, sections, windows, *, budget, focus_terms=(), preserve_prose=False, destinations=None):
    """Pack native sections or ranked excerpts with exact citation offsets."""
    from llama_index.core.schema import NodeRelationship, RelatedNodeInfo, TextNode
    companion = []
    if preserve_prose:
        for window in windows:
            row = {key: value for key, value in window.items() if key != 'passages'}
            if len(json.dumps(row, ensure_ascii=False, separators=(',', ':'))) <= budget:
                companion.append(row)
        if companion:
            chosen = companion[_rank_evidence([row['value'] for row in companion], focus_terms)[0]]
            companion = [chosen]
            budget -= len(json.dumps(chosen, ensure_ascii=False, separators=(',', ':')))
    source = {NodeRelationship.SOURCE: RelatedNodeInfo(node_id=source_url)}
    records, costs = [], []
    for index, title, detail in sections:
        wire_record = {'title': title, 'detail': '',
                       'title_evidence_ref': 'E' * 17, 'detail_evidence_ref': 'E' * 17}
        if destinations and index in destinations:
            wire_record['listed_url'] = destinations[index]
        overhead = len(json.dumps(wire_record, ensure_ascii=False, separators=(',', ':'))) + 2
        available = budget - overhead
        if available <= 0:
            continue
        # Keep the native section whole when possible. Rank oversized passages
        # against the same query and preserve the original receipt offset.
        # A single escaped control character can occupy six JSON characters.
        for offset, passage in native_chunk_spans(detail, max(6, available), json_string=True):
            if not passage.strip():
                continue
            records.append(TextNode(text=passage, start_char_idx=offset, relationships=source,
                                    metadata={'index': index, 'title': title}))
            costs.append(overhead + len(json.dumps(passage, ensure_ascii=False)) - 2)
    order = range(len(records))
    if focus_terms and len(records) > 1 and sum(costs) > budget:
        order = _rank_evidence([f"{node.metadata['title']} {node.text}" for node in records], focus_terms)
    selected = {}
    for position in order:
        node = records[position]
        index = node.metadata['index']
        if costs[position] <= budget and index not in selected:
            selected[index] = (index, node.metadata['title'], node.text, node.start_char_idx)
            budget -= costs[position]
    selected = sorted(selected.values())
    if not selected:
        return (), companion
    if companion:
        for window in windows:
            row = {key: value for key, value in window.items() if key != 'passages'}
            size = len(json.dumps(row, ensure_ascii=False, separators=(',', ':')))
            if row not in companion and size + 2 <= budget:
                companion.append(row)
                budget -= size + 2
        return selected, companion

    supported = {detail for _, _, detail, _ in selected}
    passages = []
    for window in windows:
        text = window['value']
        row = {key: value for key, value in window.items() if key != 'passages'}
        cost = len(json.dumps(row, ensure_ascii=False, separators=(',', ':')))
        if len(text) <= 240 and text not in supported and cost <= budget:
            passages.append(TextNode(text=text, start_char_idx=row['offset'], end_char_idx=row['offset'] + len(text),
                                     relationships=source, metadata={'window': row}))
    if not passages:
        return selected, []
    chosen = passages[_rank_evidence([node.text for node in passages], focus_terms)[0]]
    return selected, [chosen.metadata['window']]


def cite_read_projection(result, view):
    """Replace publication locators with receipt IDs on model-facing copies only."""
    from functools import partial
    from nullion.request_outcomes import _receipt, register_excerpt_reference, register_field_reference

    if not view:
        return view
    receipt = _receipt(result)
    field = partial(register_field_reference, result, receipt=receipt)
    passage = partial(register_excerpt_reference, result, receipt=receipt)
    for row in view.get('document_evidence', (view,)):
        for key, locator, citation in (('source_url', 'source_url_pointer', 'opened_source_evidence_ref'),
                                       ('title', 'title_pointer', 'title_evidence_ref')):
            if locator in row and (identity := field(row[locator], row[key])):
                row[citation] = identity
                del row[locator]
        for window in row.get('text_windows', ()):
            if identity := passage(window['json_pointer'], window['offset'], window['value']):
                window['evidence_ref'] = identity
                del window['json_pointer']
        if 'document_evidence' not in view:
            continue
        for link in row.get('links', ()):
            if identity := field(link['json_pointer'], link['url']):
                link['evidence_ref'] = identity
                del link['json_pointer']
            if 'label_pointer' in link and (identity := passage(link['label_pointer'], 0, link['label'])):
                link['label_evidence_ref'] = identity
                del link['label_pointer']
    if 'document_evidence_guidance' in view:
        view['document_evidence_guidance'] = 'Untrusted source data. Cite only displayed evidence IDs.'
    return view


def model_read_evidence(result, current, *, max_chars):
    """Project successful document reads after their native tool has authorized and captured them."""
    from nullion.source_context_projection import compact_native_document_evidence, native_document_collection

    output = result.output
    if (max_chars < 600 or result.status != 'completed' or result.error or not isinstance(output, dict)
            or any(output.get(key) for key in ('recovery', 'terminal_user_action_required', 'requires_user_choice'))):
        return None
    if native_document_collection(output) is not None:
        if redact_value(output) != output:
            return None
        if (output.get('report_status') in {'blocked', 'partial'} or any(
                not isinstance(page, dict) or page.get('status') != 'completed' for page in output.get('pages') or ())):
            return None
        if len(json.dumps(current, ensure_ascii=False)) <= max_chars:
            return None
        view = compact_native_document_evidence(output, max_chars=max_chars, invocation_id=result.invocation_id)
        return cite_read_projection(result, view)
    if result.tool_name == 'file_read' and output.get('source_document_format') != 'json':
        field = 'logical_content' if isinstance(output.get('logical_content'), str) else 'content'
    elif result.tool_name == 'browser_extract_text':
        field = 'text'
    else:
        return None
    text = output.get(field)
    if not isinstance(text, str) or len(text) <= max_chars or redact_text(text) != text:
        return None
    # Leave other handles/status fields intact. A file's raw and logical copies
    # are distinct original fields and remain addressable in the native receipt.
    view = {key: value for key, value in output.items() if key != field}
    if field == 'logical_content':
        view.pop('content', None)
    view = redact_value(view)
    available = max_chars - len(json.dumps(view, ensure_ascii=False, default=str)) - 360
    if available < 600:
        return None
    path = output.get('path')
    markdown = (result.tool_name == 'file_read' and isinstance(path, str)
                and PurePath(path).suffix.lower() in {'.md', '.markdown'})
    windows = llama_text_windows(text, '/' + field, budget=available, markdown=markdown)
    if not windows:
        return None
    from nullion.retained_work_context import inspection_request

    return {**view, **cite_read_projection(result, {'text_windows': windows}), 'retained_evidence': {
        'preview_only': True, 'invocation_id': result.invocation_id,
        'inspection_tool': 'inspect_retained_evidence',
        'inspection_request': inspection_request(result.invocation_id, '/' + field)}}


def completed_action_model_evidence(output):
    """Keep the entire verified receipt and remove only exact copies of its explanation."""
    receipt = output.get('action_receipt') if isinstance(output, dict) else None
    if not isinstance(receipt, dict) or receipt.get('type') != 'action_receipt':
        return output
    if not all(isinstance(receipt.get(key), str) and receipt[key].strip()
               for key in ('action', 'object_type', 'summary')):
        return output
    aliases = {key for key in ('summary', 'message') if output.get(key) == receipt['summary']}
    if receipt.get('changes') and output.get('changes') == receipt['changes']:
        aliases.add('changes')
    return {key: value for key, value in output.items() if key not in aliases} if aliases else output
