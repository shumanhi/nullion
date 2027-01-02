"""Local infographic rendering with the shared card contract, not a source capture."""
from hashlib import sha256
from io import BytesIO
from pathlib import Path

from nullion.pdf_design import card_pages_schema, render_card_pages


MAX_DRAWING_CHARS = 200_000


MAX_PHOTO_SIDE = 2880
_PHOTO = "photo"
_HREFS = ("href", "{http://www.w3.org/1999/xlink}href")


def _open_photo(path):
    """The photo as it is seen, without its metadata: (size, data URI)."""
    from base64 import b64encode
    from PIL import Image, ImageOps
    from nullion.picture_files import open_picture

    try:
        with open_picture(path) as source:
            photo = ImageOps.exif_transpose(source)
            photo = photo.convert("RGBA" if photo.has_transparency_data else "RGB")
    except (OSError, ValueError, Image.DecompressionBombError) as error:
        raise ValueError("photo_path is not a readable image") from error
    size = photo.size
    photo.thumbnail((MAX_PHOTO_SIDE, MAX_PHOTO_SIDE))
    data = BytesIO()
    photo.save(data, "PNG")
    return size, "data:image/png;base64," + b64encode(data.getvalue()).decode()


def _drawing_page(source, photo=None):
    """An SVG as a page of its own. As an image source it can neither run scripts nor load anything."""
    from base64 import b64encode
    from lxml import etree

    if not isinstance(source, str) or not source.strip() or len(source) > MAX_DRAWING_CHARS:
        raise ValueError(f"drawing_svg needs one SVG of at most {MAX_DRAWING_CHARS} characters")
    data = source.strip().encode()
    try:
        drawing = etree.fromstring(data, etree.XMLParser(resolve_entities=False, no_network=True, load_dtd=False))
    except etree.XMLSyntaxError as error:
        raise ValueError(f"drawing_svg is not well-formed: {error}") from error
    if etree.QName(drawing).localname != "svg" or etree.QName(drawing).namespace != "http://www.w3.org/2000/svg":
        raise ValueError('drawing_svg needs an <svg xmlns="http://www.w3.org/2000/svg"> root')
    if drawing.getroottree().docinfo.doctype:
        raise ValueError("drawing_svg cannot have a document type")
    try:
        left, top, width, height = map(float, drawing.get("viewBox", "").replace(",", " ").split())
    except ValueError:
        raise ValueError("drawing_svg needs a viewBox with four numbers") from None
    if not (0 < width < float("inf") and 0 < height < float("inf")):
        raise ValueError("drawing_svg needs a viewBox with a width and a height")
    if photo is not None:
        size, uri = photo
        if (left, top, width, height) != (0, 0, *size):
            raise ValueError(f'For this photo, drawing_svg needs viewBox="0 0 {size[0]} {size[1]}"')
        shown = [(element, name) for element in drawing.iter("{http://www.w3.org/2000/svg}image")
                 for name in _HREFS if element.get(name) == _PHOTO]
        if not 1 <= len(shown) <= 4:
            raise ValueError('drawing_svg needs one to four <image href="photo"> elements for the photo')
        for element, name in shown:
            element.set(name, uri)
        data = etree.tostring(drawing)
    return (f'<div class="n-card-report"><img alt="" style="display:block;width:100%;aspect-ratio:{width}/{height}" '
            f'src="data:image/svg+xml;base64,{b64encode(data).decode()}"></div>')


def input_schema():
    return {"type": "object", "additionalProperties": False, "properties": {
        "card_pages": {**card_pages_schema(), "maxItems": 1, "description": "One page of text cards. Give this or drawing_svg, not both."},
        "drawing_svg": {"type": "string", "maxLength": MAX_DRAWING_CHARS, "description": "One complete SVG drawing with a viewBox, for a picture without cards. "
            "Self-contained: no scripts, remote files or external fonts."},
        "photo_path": {"type": "string", "description": "A photo in the workspace to edit on a copy, together with drawing_svg. The SVG shows it as "
            "<image href=\"photo\"> and has a viewBox of 0 0 and the pixel width and height of the photo. Show it again with a clip-path or mask and a filter "
            "or mix-blend-mode to change one area only."},
        "output_path": {"type": "string", "description": "Optional destination .png inside the workspace."},
        "width": {"type": "integer", "minimum": 720, "maximum": 1440, "default": 800},
        "pixel_ratio": {"type": "integer", "enum": [1, 2], "default": 2}}}


def _render(html, path, width, ratio):
    import asyncio
    from concurrent.futures import ThreadPoolExecutor
    try:
        asyncio.get_running_loop()
    except RuntimeError:
        pass
    else:
        with ThreadPoolExecutor(max_workers=1, thread_name_prefix="nullion-image") as pool:
            return pool.submit(_render, html, path, width, ratio).result()
    from playwright.sync_api import sync_playwright
    from nullion.tools import _chromium_renderer_executable
    with sync_playwright() as p:
        executable = _chromium_renderer_executable(p)
        if not executable:
            raise RuntimeError("The installed Chromium renderer is unavailable")
        browser = p.chromium.launch(headless=True, executable_path=executable)
        try:
            context = browser.new_context(viewport={"width": width, "height": 900}, device_scale_factor=ratio)
            # Rendering never browses sources or fetches remote assets.
            context.route("**/*", lambda route: route.abort())
            page = context.new_page()
            page.set_content('<!doctype html><meta charset="utf-8"><style>body{margin:0}</style>' + html, wait_until="load")
            page.evaluate("async () => { await document.fonts.ready; await Promise.all([...document.images].map(i => i.decode())); }")
            report = page.locator('.n-card-report')
            box = report.bounding_box()
            if not box or box['height'] > 6000:
                raise ValueError("The image exceeds the 6000 CSS-pixel canvas. Use shorter cards or split the content into separate images; preserve required facts.")
            data = report.screenshot(type="png", animations="disabled", scale="device")
            from nullion.picture_files import open_picture
            with open_picture(BytesIO(data)) as image:
                dimensions = image.size
            path.parent.mkdir(parents=True, exist_ok=True)
            import os
            from uuid import uuid4
            temporary = path.with_name('.' + uuid4().hex + '.png')
            try:
                temporary.write_bytes(data); os.replace(temporary, path)
            finally:
                temporary.unlink(missing_ok=True)
            return dimensions
        finally:
            browser.close()


def build_handler(workspace_root=None, allowed_roots=None, *, include_principal_workspace=True):
    from nullion.html_source_reads import html_image_sources
    from nullion.tools import (ToolResult, _effective_filesystem_roots, _explicit_output_path_or_generated_artifact_path,
        _path_within_any_root, _is_approved_filesystem_path, _inline_html_local_images, ask_before_change,
        _resolve_local_workspace_file_input)
    root = Path(workspace_root).resolve() if workspace_root is not None else None
    roots = tuple(Path(p).resolve() for p in allowed_roots) if allowed_roots is not None else None

    def handler(invocation):
        effective = _effective_filesystem_roots(invocation=invocation, resolved_root=root,
            resolved_allowed_roots=roots, include_principal_workspace=include_principal_workspace)
        def fail(reason, message, *, repair=False):
            output = {"reason": reason, "failure_scope": "invocation", "executed": False}
            if repair:
                output["recovery"] = {"kind": "correct_arguments", "retry_tool_name": invocation.tool_name,
                    "approval_bypass": False, "argument_constraints": input_schema()}
            return ToolResult(invocation.invocation_id, invocation.tool_name, "failed", output, message)
        if not effective:
            return fail("workspace_required", "image_render requires an authorized workspace")
        arguments = invocation.arguments
        try:
            raw_path = arguments.get("output_path")
            if raw_path is not None and (not isinstance(raw_path, str) or not raw_path.strip() or Path(raw_path).suffix.lower() != ".png"):
                raise ValueError("Use a .png output path or omit output_path")
            drawing = arguments.get("drawing_svg")
            if drawing is not None and arguments.get("card_pages") is not None:
                raise ValueError("Use card_pages or drawing_svg, not both")
            photo_path, photo = arguments.get("photo_path"), None
            if photo_path is not None:
                if drawing is None:
                    raise ValueError("photo_path needs drawing_svg")
                source = _resolve_local_workspace_file_input(photo_path, principal_id=invocation.principal_id,
                    effective_roots=effective, trusted_filesystem_selectors=invocation.trusted_filesystem_selectors
                    ) if isinstance(photo_path, str) and photo_path.strip() else None
                if source is None:
                    raise ValueError("photo_path is not a file in the authorized workspace")
                photo = _open_photo(source)
            pages = [_drawing_page(drawing, photo)] if drawing is not None else render_card_pages(arguments.get("card_pages"), output_kind="image")
            width = arguments.get("width", 800); ratio = arguments.get("pixel_ratio", 2)
            if photo is not None:
                # The copy keeps the size of the photo, as far as the canvas allows.
                ratio = 2
                width = max(720, min(1440, photo[0][0] // 2))
            if len(pages) != 1 or type(width) is not int or not 720 <= width <= 1440 or type(ratio) is not int or ratio not in (1, 2):
                raise ValueError("Use exactly one card page, width 720–1440 and pixel_ratio 1 or 2")
        except (ValueError, TypeError) as error:
            return fail("invalid_tool_arguments", str(error), repair=True)
        path = _explicit_output_path_or_generated_artifact_path(invocation,
            raw_path=arguments.get("output_path"), suffix=".png", stem="infographic" if drawing is None else "drawing" if photo is None else "edited-photo", roots=effective)
        if photo is not None and path.exists() and path.samefile(source):
            return fail("invalid_tool_arguments", "Choose another output_path. The photo itself is never overwritten.", repair=True)
        if path.suffix.lower() != '.png':
            return fail("invalid_tool_arguments", "Use a .png output path", repair=True)
        if not _path_within_any_root(path, effective) and not _is_approved_filesystem_path(path, invocation.trusted_filesystem_selectors):
            return fail("output_path_not_allowed", "Output path is outside the authorized workspace")
        if refusal := ask_before_change(path):
            return refusal
        html, embedded = _inline_html_local_images(pages[0], principal_id=invocation.principal_id,
            output_path=path, effective_roots=effective, trusted_filesystem_selectors=invocation.trusted_filesystem_selectors)
        if any(not source.lower().startswith('data:image/') for source in html_image_sources(html)):
            return fail("invalid_tool_arguments", "Supply authorized local image files. Collect remote assets before rendering; image_render does not fetch sources.", repair=True)
        try:
            dimensions = _render(html, path, width, ratio)
        except ValueError as error:
            return fail("invalid_tool_arguments", str(error), repair=True)
        except Exception as error:
            return fail("image_render_failed", str(error))
        from nullion.artifacts import artifact_output_descriptor
        return ToolResult(invocation.invocation_id, invocation.tool_name, "completed", {
            "path": str(path), "artifact_path": str(path), "artifact_paths": [str(path)],
            "artifact_descriptors": [artifact_output_descriptor(path, role="deliverable", kind="image")],
            "type": "image", "media_type": "image/png", "width": dimensions[0], "height": dimensions[1],
            "css_width": width, "pixel_ratio": ratio, "bytes": path.stat().st_size,
            "quality_profile": "designed_image_v1", "embedded_html_images": embedded,
            "image_sha256": sha256(path.read_bytes()).hexdigest(), "visual_preview_available": path.stat().st_size <= 8 * 1024 * 1024,
            "visual_content_verified": False, "preview_guidance": "Inspect the rendered pixels before final delivery; preserve original PNG bytes."})
    return handler
