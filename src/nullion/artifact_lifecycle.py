"""Current-turn artifact selection shared by orchestration and delivery.

Files produced during repair are candidates, not an implicit delivery manifest.
Only explicit MEDIA directives or unambiguous producer receipts select outputs;
file names, user prose, and filename suffixes never imply revision ordering.
"""
from __future__ import annotations

from pathlib import Path
from collections.abc import Mapping


def identity(path: object) -> str:
    return str(Path(str(path)).expanduser().resolve())


def _output(result):
    value = result.get("output", {}) if isinstance(result, Mapping) else getattr(result, "output", {})
    return value if isinstance(value, Mapping) else {}


def _artifact_source_aliases(results, candidate_identities):
    """Resolve provenance only to already eligible, completed deliverables."""
    aliases = {}
    for result in results or ():
        status = result.get("status") if isinstance(result, Mapping) else getattr(result, "status", None)
        if status != "completed":
            continue
        for descriptor in _output(result).get("artifact_descriptors") or ():
            if not isinstance(descriptor, Mapping) or descriptor.get("role") != "deliverable":
                continue
            source = descriptor.get("source_path")
            target = descriptor.get("path")
            if (isinstance(source, str) and source and isinstance(target, str)
                    and identity(target) in candidate_identities):
                aliases.setdefault(identity(source), set()).add(identity(target))
    return aliases


def _manifests(results):
    for result in results or ():
        value = _output(result).get("artifact_delivery_manifest")
        if isinstance(value, Mapping) and value.get("version") == 1 and isinstance(value.get("selected_paths"), list):
            yield value


def delivery_manifest(results):
    selected = []
    found = False
    for value in _manifests(results):
        found = True
        covered = {identity(p) for p in value.get("candidate_paths", value["selected_paths"]) if isinstance(p, str)}
        selected = [p for p in selected if identity(p) not in covered]
        selected.extend(p for p in value["selected_paths"] if isinstance(p, str))
    return tuple(dict.fromkeys(selected)) if found else None


def reply_presents_files(results, paths):
    """Whether the reply gave each of these files its own words, so no file list has to replace it."""
    wanted = {identity(path) for path in paths}
    latest = next(reversed(list(_manifests(results))), {})
    return latest.get("reply_presents_files") is True and wanted == {identity(path) for path in latest["selected_paths"]}


EXISTING_ARTIFACT_REFERENCE_TOOLS = frozenset({"file_read", "file_search", "chat_history_search"})


def invalid_candidate_identities(results):
    invalid = set()
    for r in results or ():
        output = _output(r)
        status = r.get("status") if isinstance(r, Mapping) else getattr(r, "status", None)
        # Later writes retire an earlier invalid version, including multi-file
        # terminal receipts. Reads do not create producer versions.
        if status == "completed":
            invalid.difference_update(artifact_candidate_versions([r], include_existing_references=False))
        metadata = r.get("response_requirements") if isinstance(r, Mapping) else getattr(r, "response_requirements", None)
        validation = metadata.get("_native_artifact_validation") if isinstance(metadata, Mapping) else None
        invocation_id = r.get("invocation_id") if isinstance(r, Mapping) else getattr(r, "invocation_id", None)
        if (isinstance(validation, Mapping) and validation.get("version") == 1
                and validation.get("invocation_id") == invocation_id):
            invalid.update(identity(path) for path in validation.get("invalid_paths", ()) if isinstance(path, str))
        path = output.get("path") or output.get("artifact_path")
        if not isinstance(path, str):
            continue
        tool = r.get("tool_name") if isinstance(r, Mapping) else getattr(r, "tool_name", None)
        preserved_pdf = tool in {"pdf_create", "pdf_edit"} and output.get("previous_output_preserved") is True
        if (status == "failed" and not preserved_pdf
                and output.get("reason") in {"artifact_page_count_mismatch", "artifact_validation_failed"}):
            invalid.add(identity(path))
    return invalid


def artifact_candidate_versions(results, *, include_existing_references=True):
    """Identify completed producer receipts without treating inspections as writes."""
    versions = {}
    for result in results or ():
        status = result.get("status") if isinstance(result, Mapping) else getattr(result, "status", None)
        invocation_id = result.get("invocation_id") if isinstance(result, Mapping) else getattr(result, "invocation_id", None)
        output = _output(result)
        receipt_id = output.get("artifact_producer_receipt_id")
        if isinstance(receipt_id, str) and receipt_id:
            invocation_id = receipt_id
        if status != "completed" or not isinstance(invocation_id, str) or not invocation_id:
            continue
        descriptors = output.get("artifact_descriptors")
        if isinstance(descriptors, (list, tuple)):
            tool = result.get("tool_name") if isinstance(result, Mapping) else getattr(result, "tool_name", None)
            paths = [(row.get("path"), tool in EXISTING_ARTIFACT_REFERENCE_TOOLS
                      and row.get("origin") == "existing_workspace_artifact")
                     for row in descriptors if isinstance(row, Mapping) and row.get("role") == "deliverable"]
        else:
            many = output.get("artifact_paths")
            paths = [(path, False) for path in
                     [output.get("artifact_path"), *(many if isinstance(many, (list, tuple)) else ())]]
        for path, reference in paths:
            if isinstance(path, str) and path:
                key = identity(path)
                if not reference:
                    versions[key] = invocation_id
                elif include_existing_references:
                    # Selection makes an existing file deliverable without
                    # replacing the producer of the same underlying bytes.
                    versions.setdefault(key, invocation_id)
    return versions


def _current_manifest_selection(results):
    """Resolve independent scopes by path and producer revision, including their content seals."""
    current = artifact_candidate_versions(results)
    decisions = {}
    seals = {}
    for manifest in _manifests(results):
        covered = {identity(path) for path in manifest.get("candidate_paths", manifest["selected_paths"]) if isinstance(path, str)}
        allowed = {identity(path) for path in manifest["selected_paths"] if isinstance(path, str)}
        snapshot = manifest.get("candidate_versions")
        digests = manifest.get("verified_digests")
        sealed = ({identity(p): value for p, value in digests.items() if isinstance(p, str)}
                  if isinstance(digests, Mapping) else {})
        for path in covered | allowed:
            if (isinstance(snapshot, Mapping) and path in snapshot
                    and current.get(path) != snapshot[path]):
                # A newer producer requires a fresh choice and content review.
                decisions.pop(path, None)
                seals.pop(path, None)
            else:
                decisions[path] = path in allowed
                if path not in allowed:
                    seals.pop(path, None)
                elif sealed:
                    # Missing proof in this sealed scope cannot be borrowed from a sibling.
                    seals[path] = sealed.get(path)
    # An approval pause can precede a writer's final selection. Retain
    # the producer's original bytes across it, even for unsealed manifests.
    # A later, independently selected version owns its own receipt.
    for result in results:
        metadata = (result.get("response_requirements") if isinstance(result, Mapping)
                    else getattr(result, "response_requirements", None)) or {}
        if not (verified := metadata.get("_scheduled_producer_bytes")):
            continue
        versions = artifact_candidate_versions((result,), include_existing_references=False)
        for path, digest in verified.items():
            key = identity(path)
            if key in versions and current.get(key) == versions[key]:
                seals[key] = digest if seals.get(key, digest) == digest else None
    return decisions, seals


def _current_manifest_decisions(results):
    return _current_manifest_selection(results)[0]


def keep_selected_files(results, saved_rows):
    """Keep each producer's own selected files in a shortened copy of the turn.

    Only files the turn chose come back, so internal files a shortened row left
    out stay out.
    """
    from nullion.redaction import redact_value

    chosen = {identity(path) for row in _manifests(results) for path in row.get("selected_paths") or ()}
    for original, saved in zip(results, saved_rows, strict=True):
        output, kept = _output(original), saved.get("output")
        if not chosen or not isinstance(kept, dict):
            continue
        lost = (set(artifact_candidate_versions([original])) & chosen) - set(artifact_candidate_versions([saved]))
        if not lost:
            continue
        if isinstance(output.get("artifact_descriptors"), (list, tuple)):
            key, values = "artifact_descriptors", [row for row in output["artifact_descriptors"]
                if isinstance(row, Mapping) and row.get("role") == "deliverable" and identity(row.get("path")) in lost]
        else:
            many = output.get("artifact_paths")
            key, values = "artifact_paths", [path for path in dict.fromkeys(
                [output.get("artifact_path"), *(many if isinstance(many, (list, tuple)) else ())])
                if isinstance(path, str) and identity(path) in lost]
        present = kept.get(key)
        saved["output"] = {**kept, key: [*(present if isinstance(present, (list, tuple)) else ()), *redact_value(values)]}
    return saved_rows


def manifest_decides(results) -> bool:
    """Whether a recorded choice still covers any current file version."""
    return bool(_current_manifest_decisions(tuple(results or ())))


def restored_delivery_paths(results):
    """Current validated sibling selections may restore a packaged member format."""
    results = tuple(results or ())
    current = artifact_candidate_versions(results)
    decisions = _current_manifest_decisions(results)
    restored = set()
    for manifest in _manifests(results):
        selected = {identity(path) for path in manifest["selected_paths"] if isinstance(path, str)}
        versions = manifest.get("candidate_versions") or {}
        for path in manifest.get("restored_format_paths") or ():
            if not isinstance(path, str):
                continue
            key = identity(path)
            if (key in selected and decisions.get(key) is True and versions.get(key)
                    and versions.get(key) == current.get(key)):
                restored.add(key)
    return frozenset(restored)


def reviewed_delivery_extensions(results):
    """Current completed manifest scopes own their independently requested formats."""
    results = tuple(results or ())
    current = artifact_candidate_versions(results)
    decisions = _current_manifest_decisions(results)
    covered, extensions, found = set(), [], False
    for manifest in reversed(list(_manifests(results))):
        selected = {identity(path) for path in manifest["selected_paths"] if isinstance(path, str)}
        shadowed = bool(selected.intersection(covered))
        covered.update(identity(path) for path in manifest.get("candidate_paths", manifest["selected_paths"]) if isinstance(path, str))
        value = manifest.get("required_artifact_extensions")
        versions = manifest.get("candidate_versions") or {}
        if (not shadowed and manifest.get("review_status") == "completed" and isinstance(value, list)
                and all(isinstance(extension, str) and extension.startswith(".") for extension in value)
                and selected and all(decisions.get(path) is True and versions.get(path)
                    and versions.get(path) == current.get(path) for path in selected)):
            extensions.extend(value)
            found = True
    return tuple(dict.fromkeys(extensions)) if found else None


def filter_delivery_paths(paths, results):
    results = tuple(results or ())
    paths = list(dict.fromkeys(str(p) for p in paths if str(p or "").strip()))
    invalid = invalid_candidate_identities(results)
    paths = [p for p in paths if identity(p) not in invalid]
    selected = delivery_manifest(results)
    decisions = _current_manifest_decisions(results)
    paths = [p for p in paths if decisions.get(identity(p), True)]
    superseded = set()
    for result in results or ():
        produced = set(artifact_candidate_versions([result]))
        if not produced:
            continue
        superseded.update(identity(path) for path in _output(result).get("supersedes_artifact_paths", ())
                          if isinstance(path, str) and identity(path) not in produced)
        # In-place edits and later writes are current producer versions, even
        # when that pathname was an input to an earlier replacement.
        superseded.difference_update(produced)
    explicitly_selected = {identity(p) for p in selected or ()}
    return [p for p in paths if identity(p) not in superseded or identity(p) in explicitly_selected]


def manifest_delivery_paths(paths, results):
    """Return the authorized current selection, or None for legacy results."""
    results = tuple(results or ())
    selected = delivery_manifest(results)
    if selected is None:
        return None
    eligible = {identity(path) for path in filter_delivery_paths(paths, results)}
    current = _current_manifest_decisions(results)
    return tuple(path for path in selected if identity(path) in eligible and current.get(identity(path)) is True)


def equivalent_html_report(paths, results, preferred, *, registry, allowed_roots):
    """Choose one current native output when a single HTML report has identical copies."""
    from nullion.artifact_evidence import artifact_review_records, verified_html_delivery_variant
    from nullion.artifact_validation import MAX_TEXT_ARTIFACT_BYTES
    from nullion.artifacts import artifact_format_extension
    from nullion.scheduled_artifact_contract import STANDALONE_HTML_VARIANTS

    results = tuple(results)
    if delivery_manifest(results) is not None:
        return None
    candidates = {identity(path): path for path in filter_delivery_paths(paths, results)
        if artifact_format_extension(path) == ".html"}
    if len(candidates) < 2 or len({Path(path).parent for path in candidates}) != 1:
        return None

    def signatures():
        return [(info.st_dev, info.st_ino, info.st_mtime_ns, info.st_size)
                for info in (Path(path).stat() for path in candidates)]

    try:
        before = signatures()
    except OSError:
        return None
    sizes = {row[-1] for row in before}
    if len(sizes) != 1 or not 0 < next(iter(sizes)) <= MAX_TEXT_ARTIFACT_BYTES:
        return None
    records, _ = artifact_review_records(candidates, results, registry=registry,
        allowed_roots=allowed_roots, include_unselected=True)
    if (len(records) != len(candidates)
            or len({row.output["artifact_record_binding"]["sha256"] for row in records}) != 1):
        return None
    chosen = next((candidates[identity(path)] for path in preferred if identity(path) in candidates),
                  next(reversed(candidates.values())))
    try:
        if verified_html_delivery_variant(chosen) in STANDALONE_HTML_VARIANTS and signatures() == before:
            return chosen
    except OSError:
        pass
    return None


def select_delivery_paths(paths, results, reply, *, required_extensions=(), allow_partial=False):
    """Return (selected, ambiguous). Preserve explicit multi-file deliveries."""
    from nullion.artifacts import parse_media_directive_line, artifact_format_extension
    candidates = filter_delivery_paths(paths, results)
    # Typed output formats separate requested deliverables from supporting
    # verification files. They never decide revision ordering within a format.
    formats = {artifact_format_extension("file" + str(extension).lower()) for extension in required_extensions}
    if formats:
        restored = restored_delivery_paths(results)
        candidates = [path for path in candidates if artifact_format_extension(path) in formats
                      or identity(path) in restored]
    # A typed runtime choice owns the current versions. Later narration may
    # mention only a bundle or accidentally name a discarded working copy;
    # neither changes that choice. New or revised candidates require a fresh
    # structured selection before prose can choose their delivery.
    manifests = list(_manifests(results))
    covered = set(_current_manifest_decisions(results))
    if any(isinstance(manifest.get("candidate_versions"), Mapping) and manifest["candidate_versions"]
            for manifest in manifests):
        if all(identity(path) in covered for path in candidates):
            return candidates, False
        return [], True
    invalid = invalid_candidate_identities(results)
    by_id = {identity(p): p for p in paths if identity(p) not in invalid
             and (not formats or artifact_format_extension(p) in formats)}
    aliases = _artifact_source_aliases(results, by_id)
    explicit = []
    for line in str(reply or "").splitlines():
        directive = parse_media_directive_line(line)
        if directive is not None:
            key = identity(directive.path)
            if key in by_id:
                explicit.append(by_id[key])
            elif key in aliases:
                if len(aliases[key]) != 1:
                    return [], True
                explicit.append(by_id[next(iter(aliases[key]))])
    if explicit:
        return list(dict.fromkeys(explicit)), False
    if manifests and all(identity(path) in covered for path in candidates):
        return candidates, False
    # Distinct explicitly requested formats have no revision-order ambiguity
    # when each has exactly one completed native producer. Terminal review
    # outages may replace the caption, so prose cannot be their only selector.
    # Existing manifest exclusions and revised-candidate checks above still own
    # prior decisions; multiple candidates of one format still need selection.
    if len(formats) > 1 and len(candidates) == len(formats):
        by_format = {artifact_format_extension(path): path for path in candidates}
        produced = artifact_candidate_versions(results)
        if (set(by_format) == formats and len(by_format) == len(candidates)
                and all(identity(path) in produced for path in candidates)):
            return candidates, False
    if allow_partial and len(formats) > 1 and len(candidates) > 1:
        produced = artifact_candidate_versions(results, include_existing_references=False)
        by_format = {}
        for path in candidates:
            by_format.setdefault(artifact_format_extension(path), []).append(path)
        # Each singleton format has an independent, unambiguous native file.
        # Leave competing versions for a later selection.
        verified = [group[0] for fmt, group in by_format.items() if fmt in formats and len(group) == 1
                    and identity(group[0]) in produced]
        if verified:
            return verified, False
    return ([], True) if len(candidates) > 1 else (candidates, False)



def record_delivery_manifest(results, selected_paths, *, review_status=None, candidate_paths=None, failure_message=None,
                             review_error=None, selection_diagnostic=None, restored_format_paths=None, required_extensions=None,
                             verified_digests=None, failure_is_reply=False, reply_presents_files=None):
    """Persist a scoped final decision; sibling tasks keep their own outputs.

    `failure_is_reply` marks a failure message that already is the whole answer, so nothing is put above it.
    """
    from nullion.artifacts import artifact_paths_from_output_descriptors, output_has_artifact_descriptors
    results = list(results or ())
    # Stored conversation receipts can be reconstructed with transport-local
    # invocation ids. Keep the producer version stable across that boundary.
    for result in results:
        output = _output(result)
        status = result.get("status") if isinstance(result, Mapping) else getattr(result, "status", None)
        receipt_id = result.get("invocation_id") if isinstance(result, Mapping) else getattr(result, "invocation_id", None)
        if (isinstance(output, dict) and status == "completed" and isinstance(receipt_id, str) and receipt_id
                and (output.get("artifact_path") or output.get("artifact_paths") or output.get("artifact_descriptors"))):
            output.setdefault("artifact_producer_receipt_id", receipt_id)
    covered = list(candidate_paths or ()) + list(selected_paths)
    for r in results:
        output = _output(r)
        if output_has_artifact_descriptors(output):
            covered.extend(artifact_paths_from_output_descriptors(output))
        else:
            path = output.get("artifact_path")
            if isinstance(path, str):
                covered.append(path)
            for key in ("artifact_paths", "artifacts"):
                values = output.get(key)
                if isinstance(values, (list, tuple)):
                    covered.extend(p for p in values if isinstance(p, str))
        prior = output.get("artifact_delivery_manifest")
        if isinstance(prior, Mapping):
            covered.extend(prior.get("candidate_paths", ()))
    for r in reversed(results):
        output = _output(r)
        if isinstance(output, dict):
            prior = output.get("artifact_delivery_manifest") or {}
            status = review_status
            if status is None and set(prior.get("selected_paths", ())) == set(selected_paths):
                status = prior.get("review_status")
            restored = (restored_format_paths if restored_format_paths is not None else
                prior.get("restored_format_paths", ()) if set(prior.get("selected_paths", ())) == set(selected_paths) else ())
            selected_ids = {identity(path) for path in selected_paths}
            output["artifact_delivery_manifest"] = {"version": 1, "selected_paths": list(selected_paths),
                "restored_format_paths": [path for path in restored if identity(path) in selected_ids],
                "candidate_versions": artifact_candidate_versions(results),
                "candidate_paths": list(dict.fromkeys(covered)), "review_status": status,
                "failure_message": failure_message or (prior.get("failure_message") if not selected_paths else None)}
            recorded = output["artifact_delivery_manifest"]["failure_message"]
            # Recording a notice again does not turn it into an answer.
            output["artifact_delivery_manifest"]["failure_is_reply"] = bool(recorded) and bool(
                prior.get("failure_is_reply") if recorded == prior.get("failure_message") else failure_is_reply)
            presents = reply_presents_files
            if presents is None and set(prior.get("selected_paths", ())) == set(selected_paths):
                presents = prior.get("reply_presents_files")
            if presents:
                output["artifact_delivery_manifest"]["reply_presents_files"] = True
            digests = verified_digests
            if digests is None and set(prior.get("selected_paths", ())) == set(selected_paths):
                digests = prior.get("verified_digests")
            if digests:
                output["artifact_delivery_manifest"]["verified_digests"] = {
                    path: digest for path, digest in digests.items() if identity(path) in selected_ids}
            required = required_extensions
            if required is None and set(prior.get("selected_paths", ())) == set(selected_paths):
                required = prior.get("required_artifact_extensions")
            if required is not None:
                from nullion.artifacts import normalize_artifact_extensions
                output["artifact_delivery_manifest"]["required_artifact_extensions"] = list(normalize_artifact_extensions(required))
            if review_error is not None:
                output["artifact_delivery_manifest"]["review_error"] = str(review_error)[:200]
            elif status == "unavailable" and prior.get("review_error"):
                output["artifact_delivery_manifest"]["review_error"] = prior["review_error"]
            diagnostic = selection_diagnostic or prior.get("selection_diagnostic")
            if diagnostic is not None:
                output["artifact_delivery_manifest"]["selection_diagnostic"] = diagnostic
            return



def adopt_requested_filename_aliases(results, aliases):
    """Runtime naming copies inherit only current, selected manifest decisions.

    Called with receipts produced by the runtime alias materializer, never with
    model-supplied tool arguments. Preserve each original manifest's versions
    and review state so a later write still invalidates its approval.
    """
    import copy
    import hashlib
    results, aliases = tuple(results), tuple(aliases)
    current = artifact_candidate_versions(results)
    decisions = _current_manifest_decisions(results)
    replacements = {}
    for alias in aliases:
        output = _output(alias)
        source, target = output.get("source_path"), output.get("artifact_path")
        if (output.get("requested_filename_alias") is not True or alias.status != "completed"
                or not isinstance(source, str) or not isinstance(target, str)
                or decisions.get(identity(source)) is not True):
            continue
        try:
            if (Path(source).suffix.lower() != Path(target).suffix.lower()
                    or not Path(source).is_file() or not Path(target).is_file()):
                continue
            def digest(path):
                value = hashlib.sha256()
                with Path(path).open("rb") as stream:
                    for chunk in iter(lambda: stream.read(1024 * 1024), b""):
                        value.update(chunk)
                return value.digest()
            if digest(source) != digest(target):
                continue
        except OSError:
            continue
        replacements[identity(source)] = (target, alias)
    for manifest in list(_manifests(results)):
        versions = manifest.get("candidate_versions") or {}
        active = {identity(path): replacements[identity(path)] for path in manifest["selected_paths"]
            if identity(path) in replacements and versions.get(identity(path)) == current.get(identity(path))}
        if not active:
            continue
        adopted = copy.deepcopy(manifest)
        adopted["selected_paths"] = [active[identity(path)][0] if identity(path) in active else path
                                     for path in manifest["selected_paths"]]
        adopted["candidate_paths"] = list(dict.fromkeys([*manifest.get("candidate_paths", manifest["selected_paths"]),
                                                       *(target for target, alias in active.values())]))
        adopted["candidate_versions"] = {**versions, **artifact_candidate_versions([alias for target, alias in active.values()])}
        adopted["restored_format_paths"] = [active[identity(path)][0] if identity(path) in active else path
                                            for path in manifest.get("restored_format_paths") or ()]
        # One new scoped decision follows the aliases without rewriting history.
        list(active.values())[-1][1].output["artifact_delivery_manifest"] = adopted


def partial_artifact_delivery(results):
    """Keep the shared partial caption for the current native selection."""
    selected = delivery_manifest(results)
    if not selected:
        return False
    manifests = list(_manifests(results))
    return bool(manifests and manifests[-1].get("review_status") == "partial"
                and manifest_delivery_paths(selected, results))



def publication_file_digests(paths, results):
    """Seal only existing, selected outputs. Never substitute new bytes for reviewed ones."""
    from nullion.artifacts import file_digest

    results = tuple(results or ())
    selected = delivery_manifest(results)
    decisions, seals = _current_manifest_selection(results)
    allowed = ({identity(p) for p in filter_delivery_paths(selected, results)
                if decisions.get(identity(p)) is True} if selected is not None else None)
    digests = {}
    for raw in paths:
        if not isinstance(raw, (str, Path)):
            continue
        try:
            file = Path(raw).resolve(strict=True)
            key = identity(file)
            if allowed is not None and key not in allowed:
                continue
            if file.is_file() and file.stat().st_size:
                digest = file_digest(file)
                if key not in seals or seals[key] == digest:
                    digests[str(file)] = digest
        except (OSError, RuntimeError, ValueError):
            continue
    return digests


def artifact_review_unavailable(results) -> bool:
    """Read diagnostic state without selecting public content."""
    selected = delivery_manifest(results)
    if not selected:
        return False
    statuses = {}
    for manifest in _manifests(results):
        for p in manifest.get("candidate_paths", manifest["selected_paths"]):
            if isinstance(p, str):
                statuses[identity(p)] = manifest.get("review_status")
    if any(statuses.get(identity(p)) == "unavailable" for p in selected):
        return True
    return False


def terminal_failure_is_reply(results):
    """Whether the recorded failure message already is the whole answer."""
    manifest = next((row for row in reversed(list(_manifests(results)))
                     if isinstance(row.get("failure_message"), str) and row["failure_message"].strip()), {})
    return manifest.get("failure_is_reply") is True


def artifact_terminal_failure_reply(results, *, user_message=None):
    from nullion.request_delivery_requirements import reviewed_request_delivery_requirements
    current = reviewed_request_delivery_requirements(results, user_message)
    if current is not None:
        if isinstance(current.get('partial_reply'), str) and current['partial_reply'].strip():
            return current['partial_reply']
        if not current['required_attachment_extensions']:
            return None
    if delivery_manifest(results):
        return None
    for manifest in reversed(list(_manifests(results))):
        if isinstance(manifest.get("failure_message"), str) and manifest["failure_message"].strip():
            return manifest["failure_message"]
    return None


def local_artifact_download_recovery(invocation, results):
    """Redirect mistaken downloads of already-created files without network access."""
    if invocation.tool_name != "file_download":
        return None
    from urllib.parse import urlparse, unquote
    from nullion.tools import ToolResult
    parsed = urlparse(str(invocation.arguments.get("url") or ""))
    if parsed.scheme != "file" or parsed.netloc not in {"", "localhost"}:
        return None
    path = Path(unquote(parsed.path)).expanduser()
    requested_path = path
    known = set()
    for result in results or ():
        output = _output(result)
        status = result.get("status") if isinstance(result, Mapping) else getattr(result, "status", None)
        if status != "completed":
            continue
        for value in [output.get("artifact_path"), *(output.get("artifact_paths") or ())]:
            if isinstance(value, str):
                known.add(identity(value))
    if not path.is_absolute() or identity(path) not in known or not path.is_file():
        targets = _artifact_source_aliases(results, known).get(identity(path), set())
        if path.is_absolute() and len(targets) > 1:
            return ToolResult(invocation.invocation_id, invocation.tool_name, "failed", {
                "reason": "local_artifact_revision_selection_required", "suppress_activity": True,
                "recovery": {"kind": "select_generated_artifact", "candidate_paths": sorted(targets)}},
                "Several generated revisions share that original path. Select the intended generated artifact; no download ran.")
        if not path.is_absolute() or len(targets) != 1:
            return None
        path = Path(next(iter(targets)))
        if not path.is_file():
            return None
    message = "This file is already available locally. Inspect it with file_read; no download is needed."
    return ToolResult(invocation.invocation_id, invocation.tool_name, "failed", {
        "reason": "local_artifact_already_available", "path": str(requested_path), "suppress_activity": True,
        **({"resolved_artifact_path":str(path)} if path != requested_path else {}),
        "recovery": {"kind": "inspect_local_artifact", "tool_name": "file_read", "arguments": {"path": str(path)}}}, message)


def artifact_read_reference_recovery(invocation, results, *, registry=None):
    """Offer exact retained paths once before an unknown artifact read.

    This never resolves a guessed alias or reads a file. An intentional read of
    a different resource may be repeated and still uses normal boundary policy.
    """
    if invocation.tool_name != 'file_read':
        return None
    rows = list(results or ())
    reason = 'artifact_read_reference_selection_required'
    if any(_output(row).get('reason') == reason for row in rows):
        return None
    requested = invocation.arguments.get('path')
    if not isinstance(requested, str) or not Path(requested).is_absolute():
        return None
    paths = set()
    for row in rows:
        status = row.get('status') if isinstance(row, Mapping) else getattr(row, 'status', None)
        if status != 'completed':
            continue
        output = _output(row)
        values = [output.get('artifact_path')]
        if isinstance(output.get('artifact_paths'), (list, tuple)):
            values.extend(output['artifact_paths'])
        descriptors = output.get('artifact_descriptors')
        descriptors = descriptors if isinstance(descriptors, (list, tuple)) else ()
        values.extend(descriptor.get(key) for descriptor in descriptors
                      if isinstance(descriptor, Mapping) for key in ('path', 'source_path'))
        paths.update(value for value in values if isinstance(value, str) and Path(value).is_absolute())
    # Lexical normalization suffices for this advisory check. Do not probe an
    # unknown resource's existence or follow its symlinks before access policy.
    from os.path import normpath
    if not paths or normpath(requested) in {normpath(path) for path in paths}:
        return None
    candidates = sorted(path for path in paths if Path(path).suffix.casefold() == Path(requested).suffix.casefold())
    if not candidates:
        return None
    if registry is not None:
        roots = getattr(registry, 'filesystem_allowed_roots', None)
        from nullion.tools import _filesystem_roots_for_principal, _principal_workspace_file_roots
        allowed = [*_filesystem_roots_for_principal(invocation.principal_id, roots() if callable(roots) else ()),
                   *_principal_workspace_file_roots(invocation.principal_id)]
        if any(Path(normpath(requested)).is_relative_to(Path(normpath(str(root)))) for root in allowed):
            return None
    from nullion.tools import ToolResult
    return ToolResult(invocation.invocation_id, invocation.tool_name, 'failed', {
        'reason': reason, 'executed': False, 'suppress_activity': True,
        'recovery': {'kind': 'select_retained_artifact', 'tool_name': 'file_read',
                     'retry_tool_name': 'file_read',
                     'candidate_paths': candidates, 'approval_bypass': False}},
        'That path is not one of the retained artifact paths. No file was read. '
        'If inspecting a retained artifact, copy its exact candidate path; do not abbreviate or invent it. '
        'If the user request requires a different file, retry that exact path to use its normal access policy.')


def artifact_deletion_recovery(invocation, results, *, registry):
    """Offer one non-destructive creation attempt before a deletion approval."""
    if invocation.tool_name != 'terminal_exec':
        return None
    flow = invocation.flow_context or {}
    if not flow.get('requested_artifact_extensions') or flow.get('requires_new_artifact_content') is not True:
        return None
    if any(_output(result).get('reason') == 'artifact_deletion_alternative_available' for result in results or ()):
        return None
    from nullion.tools import ToolResult, _terminal_delete_targets_for_invocation, _terminal_execution_cwd_from_registry
    targets = _terminal_delete_targets_for_invocation(invocation,
        execution_cwd=_terminal_execution_cwd_from_registry(registry, invocation.principal_id))
    if not targets:
        return None
    message = (
        'This command includes deletion and would require confirmation. No command ran. '
        'If deletion is unnecessary to create the requested files, use unique workspace temporary paths '
        'and create the outputs without deleting existing paths. If deletion is essential to the user request, '
        'retry that action to request its normal approval. Do not claim a deletion or successful creation yet.'
    )
    return ToolResult(invocation.invocation_id, invocation.tool_name, 'failed', {
        'reason':'artifact_deletion_alternative_available', 'command_executed':False,
        'recovery':{'kind':'try_non_destructive_creation','retry_tool_name':'terminal_exec','approval_bypass':False},
        'suppress_activity':True}, message)
