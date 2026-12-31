"""The short menu below an answer: what the person could want next, by number.

Every way to an answer goes through this file. `ask_for_next_steps` asks for the menu in the request that writes the answer, so it costs no
request of its own. `take_next_steps` reads it back from an answer form, and `offer_next_steps` puts it below the finished answer.
`written_options` finds the menu that a reply in plain text ends with.
A menu is optional: a missing or broken one never costs the answer, and picking an option confirms nothing.
"""

import re
import unicodedata

from jsonschema import Draft202012Validator

FIELD = 'next_steps'
NOTHING_NEXT = 'nothing_next'
OPTED_OUT = 'user_opt_out'
# Nullion's own menu below an answer that is not complete. Its second option ends the request.
GO_ON = {'question': 'Continue or stop?', 'options': ['Continue with the same requirements', 'Stop here']}
STOP_OPTION = 2

_WHAT = ('one short question and two to four distinct options in the answer language, for what you can do next with this very result, '
         'such as acting on it, showing other choices or a reminder. If something that was asked for is still missing and can still be got, the first option gets exactly that. State no findings or counts in them. '
         'Give them also for a short or partial answer')
_FORM_RULE = f'Always fill in {FIELD}: {_WHAT}. The answer itself offers nothing further.'
_TEXT_RULE = (
    f'If your final reply gives a result with a clear next step, end it with {_WHAT}. Number these options and nothing else in the reply. '
    'They are plain text, not a tool call. Leave them out of small talk, and if the reply asks for something you need, '
    'only reports a finished action, or has to keep an exact format that the user asked for.')


def _field():
    from nullion.chat_text import present_user_choices_definition

    menu = present_user_choices_definition()['input_schema']
    menu = {**menu, 'properties': {**menu['properties'], 'options': {**menu['properties']['options'], 'maxItems': 4}}}
    return {'anyOf': [menu, {'enum': [NOTHING_NEXT, OPTED_OUT]}], 'description': (
        f'The menu below the answer: {_WHAT}. Use {NOTHING_NEXT} only if no sensible next step exists, '
        f'and {OPTED_OUT} only if the user declined suggestions.')}


def ask_for_next_steps(payload, form=None):
    """The request with the menu in it: as a field of the answer form if there is one, else in words."""
    if form is None:
        return {**payload, 'system': str(payload.get('system') or '') + '\n' + _TEXT_RULE}

    def asked(tool):
        if tool['name'] != form:
            return tool
        schema = tool['input_schema']
        return {**tool, 'input_schema': {**schema, 'properties': {**schema.get('properties', {}), FIELD: _field()},
                                         'required': [*schema.get('required', ()), FIELD]}}

    return {**payload, 'tools': [asked(tool) for tool in payload['tools']], 'system': str(payload.get('system') or '') + '\n' + _FORM_RULE}


def take_next_steps(response, form, diagnostics=None):
    """(the response without the menu, the menu or None). The timing record learns what became of it, without any of its text."""
    if not isinstance(response, dict) or not isinstance(response.get('content'), list):
        return response, None
    content, menu, state = [], None, 'omitted'
    for block in response['content']:
        fields = block.get('input') if isinstance(block, dict) and block.get('type') == 'tool_use' and block.get('name') == form else None
        if isinstance(fields, dict) and FIELD in fields:
            block = {**block, 'input': {key: value for key, value in fields.items() if key != FIELD}}
            given = fields[FIELD]
            # In several submissions, the wish for no menu wins, then the first usable one.
            if not Draft202012Validator(_field()).is_valid(given):
                state = 'malformed' if menu is None else state
            elif menu is None or given == OPTED_OUT:
                menu, state = given, given if isinstance(given, str) else 'submitted'
        content.append(block)
    if diagnostics is not None:
        diagnostics['writer_next_steps'] = state
    return {**response, 'content': content}, menu


def menu_below(menu, answer):
    """The menu together with the answer it was written for. Nothing is added to the answer itself."""
    return {**menu, 'answer': answer} if isinstance(menu, dict) else menu


def _words(text):
    # Where a link leads may change on the way to the reader, its name does not.
    return set(re.findall(r'\w+', re.sub(r'\]\([^)]*\)|https?://\S+', ' ', text or '')))


def _still_there(answer, reply):
    """Whether the reply still holds this answer: at least half of its words.

    Cleaning, links and notes leave most words in place. An error message in its place does not. In doubt, only the menu is lost.
    """
    words = _words(answer)
    return bool(words) and 2 * len(words & _words(reply)) >= len(words)


def _receipt_asks(results):
    """Whether the newest receipt of something asks the person a numbered question. It stands below the answer."""
    from nullion.markdown_tables import markdown_numbered_groups

    newest = {}
    for result in results:
        receipt = result.output.get('action_receipt') if isinstance(getattr(result, 'output', None), dict) else None
        if isinstance(receipt, dict) and result.status == 'completed':
            newest[receipt.get('object_type'), receipt.get('object_id')] = str(receipt.get('must_say') or '')
    return any(markdown_numbered_groups(text)[0] for text in newest.values() if text)


def offer_next_steps(reply, menu, results):
    """Put the menu below its answer: (reply, options). Only its options are numbered.

    A question that Nullion needs answered comes first, because a number can mean only one menu.
    """
    from nullion.chat_text import render_choice_reply
    from nullion.live_tracking_tools import pending_tracking_clarification
    from nullion.markdown_tables import reserve_choice_numbers

    if not isinstance(menu, dict) or not _still_there(menu.get('answer'), reply) or pending_tracking_clarification(results) or _receipt_asks(results):
        return reply, ()
    try:
        return render_choice_reply(reserve_choice_numbers(reply), {key: menu[key] for key in ('question', 'options')})
    except ValueError:
        return reply, ()


def add_above_menu(answer, note):
    """The answer with a note below it. A menu that the answer ends with stays last, with its question."""
    from nullion.chat_text import UserMessage, render_user_message

    menu = ''
    if options := written_options(f'{note}\n\n{answer}'):  # The note is an answer too, so the reply may be only a menu.
        above = answer.rpartition(f'1. {options[0]}')[0].rstrip()
        start = max(above.rfind('\n\n') if '\n\n' in above else above.rfind('\n'), 0)
        answer, menu = answer[:start].rstrip(), answer[start:].strip()
    return render_user_message(UserMessage(paragraphs=tuple(filter(None, (answer, note, menu)))))


def written_options(text):
    """The options of a menu that the model wrote itself: the only numbered list of the reply, at its very end, below a question.

    A list of steps or results has no question above it, or only a heading, so it is no menu. A question that opens the reply
    is its headline, also when it repeats what the user asked: a menu comes below an answer.
    """
    from nullion.markdown_tables import markdown_numbered_groups

    if not isinstance(text, str) or not text.strip():
        return ()
    groups, _ = markdown_numbered_groups(text)
    if len(groups) != 1 or not 2 <= len(groups[0]) <= 4 or list(groups[0]) != [str(number) for number in range(1, len(groups[0]) + 1)]:
        return ()
    labels = [' '.join(lines) for lines in groups[0].values()]
    *_, last = text.rstrip().splitlines()
    above, found, _ = text.rpartition(f'1. {labels[0]}')
    question = above.rstrip().rstrip('*_')
    answer, _, asked = question.rpartition('\n')
    if not all(labels) or not found or not last.endswith(labels[-1]) or not answer.strip() or asked.lstrip().startswith('#'):
        return ()
    return tuple(labels) if 'QUESTION MARK' in unicodedata.name(question[-1], '') else ()
