"""Compares the fields that a tool declares for its output with a real receipt."""


def missing_fields(spec, output, *, only=None):
    """The declared paths and fields that this output doesn't have. A list counts by its first row."""
    missing = []
    for path, fields in spec.output_fields.items():
        if only is not None and path not in only:
            continue
        found = output
        for part in path.split("."):
            found = found.get(part.removesuffix("[]")) if isinstance(found, dict) else None
            if part.endswith("[]"):
                found = found[0] if isinstance(found, list) and found else None
        if found is None and path in output and not fields:
            continue
        missing += [path] if found is None else [f"{path}.{field}" for field in fields if field not in found]
    return missing
