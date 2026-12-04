"""Runtime observations for the source-check section of a scheduled report."""
from collections import Counter
from datetime import UTC, datetime
from ipaddress import ip_address

_RECEIPT_KEY = '_native_scheduled_source_check'
_STALE = ('_retained_observation', '_native_reused_observation')


def record_source_check(spec, invocation, result):
    from nullion.research_budget import is_research_tool

    metadata = result.response_requirements or {}
    if any(metadata.get(flag) for flag in _STALE):
        return
    output = result.output if isinstance(result.output, dict) else {}
    if output.get('executed') is False or result.status not in {'completed', 'failed'}:
        return
    if not is_research_tool(spec, invocation.arguments, result):
        return

    status = 'failed' if (result.error or output.get('goal_status') == 'blocked'
                          or output.get('terminal_user_action_required') is True) else result.status
    outcomes = output.get('query_outcomes') if spec.name == 'web_search' else output.get('pages')
    failed_checks = sum(isinstance(row, dict) and (row.get('status') != 'completed' or bool(row.get('error')))
                        for row in outcomes) if isinstance(outcomes, list) else 0
    if failed_checks and status == 'completed':
        status = 'partial'
    check = {'tool': spec.name, 'status': status, 'checked_at': datetime.now(UTC).isoformat(timespec='seconds')}
    if failed_checks:
        check['failed_subchecks'] = failed_checks
    if status != 'completed':
        code = output.get('status_code')
        reason = output.get('reason')
        check['limitation'] = ('access_denied' if code in (401, 403) else
                               'rate_limited' if code == 429 else
                               'no_usable_records' if reason == 'no_usable_search_results' else
                               'incomplete_checks' if status == 'partial' else 'read_failed')
    if spec.name == 'web_search' and status in {'completed', 'partial'}:
        from nullion.search_coverage import public_source_url

        records = output.get('results')
        urls = (row.get('url') for row in records if isinstance(row, dict)) if isinstance(records, list) else ()
        domains = sorted({target.hostname for raw in urls if (target := public_source_url(raw))
                          and _public_host_label(target.hostname)})
        if domains:
            check['result_hosts'] = domains[:8]
    result.response_requirements = {**metadata, _RECEIPT_KEY: check}


def _public_host_label(host):
    if not host or '.' not in host or host.rstrip('.').endswith(('.localhost', '.local', '.internal')):
        return False
    try:
        return ip_address(host.rstrip('.')).is_global
    except ValueError:
        return True


def source_checks(results):
    """Use only fresh, observed invocations, including observed source failures."""
    checks = {}
    for result in results:
        metadata = result.response_requirements or {}
        check = metadata.get(_RECEIPT_KEY)
        if isinstance(check, dict) and not any(metadata.get(flag) for flag in _STALE):
            checks[result.invocation_id] = (result, check)
    return list(checks.values())


def summarize_source_checks(checks):
    groups = {}
    for _, check in checks:
        tool = check['tool']
        if tool not in groups:
            groups[tool] = {'tool': tool, 'counts': Counter(), 'checked_at': check['checked_at']}
        row = groups[tool]
        row['counts'][check['status']] += 1
        row['checked_at'] = max(row['checked_at'], check['checked_at'])
        if domains := check.get('result_hosts'):
            row['result_hosts'] = list(dict.fromkeys([*row.get('result_hosts', ()), *domains]))[:8]
        if limitation := check.get('limitation'):
            row['limitations'] = list(dict.fromkeys([*row.get('limitations', ()), limitation]))
        if count := check.get('failed_subchecks'):
            row['failed_subchecks'] = row.get('failed_subchecks', 0) + count
    return {'checks_by_tool': list(groups.values())[:12], 'additional_tools': max(0, len(groups) - 12)}


def report_source_checks(result):
    presentation = result.get('response_presentation') or {}
    outcomes = (presentation.get('request_outcomes') or {}).get('outcomes', ())
    audits = [item for item in outcomes if isinstance(item, dict) and item.get('kind') == 'source_checks']
    return next((item for item in audits if item.get('required') is True), audits[0] if audits else {})


def source_check_section(result):
    from html import escape

    if report_source_checks(result).get('status') != 'verified':
        return ''
    checks = source_checks(result.get('tool_results') or ())
    if not checks:
        return ''
    audit = summarize_source_checks(checks)
    rows = []
    for row in audit['checks_by_tool']:
        checked_at = escape(row['checked_at'], quote=True)
        counts = ', '.join(f'{count} {status}' for status, count in sorted(row['counts'].items()))
        limits = ', '.join(item.replace('_', ' ') for item in row.get('limitations', ()))
        if domains := row.get('result_hosts'):
            limits += ('; ' if limits else '') + 'Result hosts: ' + ', '.join(domains)
        tool = escape(row['tool'].replace('_', ' ').capitalize())
        rows.append(f"<tr><td>{tool}</td><td><time datetime=\"{checked_at}\">{checked_at}</time></td>"
                    f"<td>{escape(counts)}</td><td>{escape(limits or 'None observed')}</td></tr>")
    additional = audit['additional_tools']
    footer = f'<p>Additional tool types checked: {additional}.</p>' if additional else ''
    return ('<section class="nullion-source-checks"><h2>Source check log</h2>'
            '<table><thead><tr><th>Source tool</th><th>Last checked (UTC)</th><th>Checks</th><th>Notes</th>'
            '</tr></thead><tbody>' + ''.join(rows) + '</tbody></table>' + footer + '</section>')


def append_source_check_log(document, section):
    """Render the acquired source audit into a selected HTML report."""
    from html.parser import HTMLParser

    if not section or section in document:
        return document

    class BodyBoundary(HTMLParser):
        end = None

        def handle_endtag(self, tag):
            if self.end is None and tag in ('body', 'html'):
                self.end = self.getpos()

    parser = BodyBoundary(convert_charrefs=False)
    parser.feed(document)
    parser.close()
    if parser.end is None:
        return document + section
    line, column = parser.end
    index = sum(len(part) + 1 for part in document.split('\n', line - 1)[:-1]) + column
    return document[:index] + section + document[index:]
