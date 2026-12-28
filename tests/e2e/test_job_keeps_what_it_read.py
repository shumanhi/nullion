"""A scheduled run read its command results in full once. They stay in front of it until it moves on."""
import json

import pytest

from tests.e2e.test_scheduled_report_completion import run_scheduled, setup_runtime, telegram_boundary, text_response, tool_response
from tests.workflow_provider_protocol import workflow_provider_reply

FACTS = [f'計測 {n} は {4100 + n} 件' for n in range(60)]


@pytest.mark.parametrize('moves_on', [False, True])
@pytest.mark.parametrize('note', [85, 250], ids=['short', 'long'])
def test_an_overview_of_command_results_stays_whole_up_to_its_size(tmp_path, monkeypatch, note, moves_on):
    from nullion import crons
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec

    runtime = setup_runtime(tmp_path, monkeypatch)
    monkeypatch.setenv('NULLION_CODE_MODE', 'on')
    deliveries, send = telegram_boundary(monkeypatch)
    registry = ToolRegistry(filesystem_allowed_roots=(tmp_path,))

    def command(invocation):
        part = int(invocation.arguments['command'])
        rows = [{'fact': fact, 'note': '補足 ' * 90} for fact in FACTS[part * 20:part * 20 + 20]]
        return ToolResult(invocation.invocation_id, invocation.tool_name, 'completed',
                          {'stdout': json.dumps(rows, ensure_ascii=False), 'exit_code': 0, 'command_executed': True})

    registry.register(ToolSpec('terminal_exec', 'Read current measurements', ToolRiskLevel.LOW,
                               ToolSideEffectClass.DANGEROUS_EXEC, False, 5), command)
    job = crons.add_cron('計測', '* * * * *', '計測を確認して報告。', enabled=False, delivery_channel='telegram', delivery_target='2222')
    views = {}

    class Model:
        rounds = 0

        def create(self, **options):
            if reply := workflow_provider_reply(options, completion=True):
                return reply
            self.rounds += 1
            assert self.rounds < 25, 'The job never ended'
            views[self.rounds] = json.dumps(options['messages'], ensure_ascii=False)
            reply = self.answer({tool['name'] for tool in options.get('tools') or ()})
            for block in reply['content']:
                if 'id' in block:
                    block['id'] += str(self.rounds)
            return reply

        def answer(self, names):
            def program(code, *tools):
                return tool_response('code_mode', {'tool_names': list(tools), 'code': code})

            if self.rounds == 1:
                return tool_response('request_tool_scope', {
                    'capabilities': ['local_shell'], 'tool_names': ['terminal_exec'], 'required_tool_names': [], 'research_effort': 'standard',
                    'required_outcomes': [{'id': 'count', 'kind': 'fact', 'description': '計測'}]})
            if self.rounds == 2:
                return program("import json\nparts = [call_tool('terminal_exec', {'command': str(n)})['output']['stdout'] for n in range(3)]\n"
                               "len(parts)", 'terminal_exec')
            if self.rounds == 3:
                return program("rows = [row for part in parts for row in json.loads(part)]\n"
                               "{f'part{n}': ' '.join(row['fact'] + '。' + row['note'][:NOTE] for row in rows[n * 10:n * 10 + 10]) for n in range(6)}".replace('NOTE', str(note)))
            if self.rounds == 4:
                return program("len(rows)") if not moves_on else program(
                    "len(call_tool('terminal_exec', {'command': '0'})['output']['stdout'])", 'terminal_exec')
            return text_response('、'.join(FACTS[:3]))

    result = run_scheduled(job, Model(), runtime, registry, send)
    shown = {step: sum(fact in view for fact in FACTS) for step, view in views.items()}
    assert shown[4] == len(FACTS), shown
    # A program's own overview stays whole up to 8,000 characters, whatever the run does next. A longer one keeps the start
    # of each part, and the run can open the rest without asking for it again.
    assert (shown[5] == len(FACTS)) is (note == 85), shown
    assert all(FACTS[part * 10] in views[5] for part in range(6)) and 'inspect_retained_evidence' in views[5]
    assert deliveries, result
