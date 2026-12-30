"""Recover rendered images using the active, authorized browser resource."""

from __future__ import annotations

import logging
import time
from io import BytesIO
from pathlib import Path
from typing import Callable, Mapping
from uuid import uuid4

from nullion.artifacts import ARTIFACT_ROLE_SOURCE, artifact_output_descriptor
from nullion.tools import (
    ToolInvocation,
    ToolRegistry,
    ToolResult,
    normalize_tool_status,
)

logger = logging.getLogger(__name__)


_RENDERED_IMAGE_URL_EXTRACTION_SCRIPT = """
(() => {
  const absoluteUrl = (value) => {
    try {
      const url = new URL(String(value || ''), location.href);
      if (!['http:', 'https:'].includes(url.protocol)) return '';
      url.hash = '';
      return url.href;
    } catch (_) {
      return '';
    }
  };
  const srcsetUrls = (value) => String(value || '')
    .split(',')
    .map((part) => absoluteUrl(part.trim().split(/\\s+/)[0] || ''))
    .filter(Boolean);
  const visible = (el) => {
    if (!el) return false;
    const style = window.getComputedStyle(el);
    const rect = el.getBoundingClientRect();
    return style.display !== 'none' && style.visibility !== 'hidden' && rect.width > 0 && rect.height > 0;
  };
  const scored = [];
  const push = (url, el, role) => {
    if (!url) return;
    const rect = el && el.getBoundingClientRect ? el.getBoundingClientRect() : {width: 0, height: 0};
    scored.push({
      url,
      role,
      alt: el && el.getAttribute ? (el.getAttribute('alt') || '') : '',
      width: Math.round(rect.width || 0),
      height: Math.round(rect.height || 0),
      x: Math.max(0, Math.round(rect.left || 0)),
      y: Math.max(0, Math.round(rect.top || 0)),
      area: Math.round((rect.width || 0) * (rect.height || 0)),
      visible: visible(el)
    });
  };
  for (const img of Array.from(document.images || [])) {
    push(absoluteUrl(img.currentSrc || img.src), img, 'img');
    for (const attr of ['srcset', 'data-srcset', 'data-lazy-srcset']) {
      for (const url of srcsetUrls(img.getAttribute(attr))) push(url, img, attr);
    }
    for (const attr of ['data-src', 'data-original', 'data-lazy-src']) {
      push(absoluteUrl(img.getAttribute(attr)), img, attr);
    }
  }
  for (const source of Array.from(document.querySelectorAll('picture source, source[srcset]'))) {
    for (const attr of ['srcset', 'data-srcset']) {
      for (const url of srcsetUrls(source.getAttribute(attr))) push(url, source, `source_${attr}`);
    }
  }
  const seen = new Set();
  return scored
    .filter((item) => item.url && !seen.has(item.url) && seen.add(item.url))
    .sort((a, b) => Number(b.visible) - Number(a.visible) || b.area - a.area)
    .slice(0, 30);
})()
"""


def _browser_image_collect_needs_rendered_recovery(invocation: ToolInvocation, result: ToolResult) -> bool:
    if invocation.tool_name != "browser_image_collect" or normalize_tool_status(result.status) != "failed":
        return False
    output = result.output if isinstance(result.output, dict) else {}
    if output.get("reason") not in {"image_collection_failed", "no_image_candidates"}:
        return False
    page_url = invocation.arguments.get("page_url")
    if not isinstance(page_url, str) or not page_url.strip():
        return False
    image_urls = invocation.arguments.get("image_urls")
    return not (isinstance(image_urls, list) and any(isinstance(url, str) and url.strip() for url in image_urls))


def _rendered_image_urls_from_browser_result(result: ToolResult) -> list[str]:
    output = result.output if isinstance(result.output, dict) else {}
    raw_items = output.get("result")
    if not isinstance(raw_items, list):
        return []
    urls: list[str] = []
    seen: set[str] = set()
    for item in raw_items:
        if not isinstance(item, dict):
            continue
        raw_url = item.get("url")
        if not isinstance(raw_url, str) or not raw_url.strip() or raw_url in seen:
            continue
        seen.add(raw_url)
        urls.append(raw_url)
    return urls


def _rendered_image_crop_candidates_from_browser_result(result: ToolResult) -> list[dict[str, object]]:
    output = result.output if isinstance(result.output, dict) else {}
    raw_items = output.get("result")
    if not isinstance(raw_items, list):
        return []
    candidates: list[dict[str, object]] = []
    for item in raw_items:
        if not isinstance(item, dict):
            continue
        try:
            x = int(float(item.get("x") or 0))
            y = int(float(item.get("y") or 0))
            width = int(float(item.get("width") or 0))
            height = int(float(item.get("height") or 0))
            area = int(float(item.get("area") or width * height))
        except (TypeError, ValueError):
            continue
        if width < 48 or height < 48 or area < 4096:
            continue
        candidates.append({**item, "x": x, "y": y, "width": width, "height": height, "area": area})
    return sorted(
        candidates, key=lambda item: (bool(item.get("visible")), int(item.get("area") or 0)), reverse=True
    )


def _materialize_rendered_image_crop(
    *,
    screenshot_result: ToolResult,
    crop_candidate: Mapping[str, object],
    principal_id: str,
    output_stem: object,
    page_url: str,
) -> ToolResult | None:
    output = screenshot_result.output if isinstance(screenshot_result.output, dict) else {}
    screenshot_path = str(output.get("path") or output.get("artifact_path") or "").strip()
    if not screenshot_path:
        return None
    try:
        from nullion.picture_files import open_picture
    except ModuleNotFoundError:
        return None
    try:
        source_path = Path(screenshot_path).expanduser()
        with open_picture(source_path) as image:
            image_width, image_height = image.size
            viewport_width = int(output.get("viewport_width") or output.get("image_width") or image_width)
            viewport_height = int(output.get("viewport_height") or output.get("image_height") or image_height)
            scale_x = image_width / max(1, viewport_width)
            scale_y = image_height / max(1, viewport_height)
            left = max(0, int(int(crop_candidate["x"]) * scale_x))
            top = max(0, int(int(crop_candidate["y"]) * scale_y))
            right = min(image_width, int((int(crop_candidate["x"]) + int(crop_candidate["width"])) * scale_x))
            bottom = min(image_height, int((int(crop_candidate["y"]) + int(crop_candidate["height"])) * scale_y))
            if right - left < 48 or bottom - top < 48:
                return None
            cropped = image.crop((left, top, right, bottom)).convert("RGB")
            buffer = BytesIO()
            cropped.save(buffer, format="PNG")
    except Exception:
        logger.debug("Rendered image crop materialization failed", exc_info=True)
        return None
    from nullion.artifacts import artifact_path_for_generated_workspace_file

    path = artifact_path_for_generated_workspace_file(
        principal_id=principal_id,
        suffix=".png",
        stem=str(output_stem or "browser-image-crop").strip() or "browser-image-crop",
    )
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(buffer.getvalue())
    crop_output = {
        "image_paths": [str(path)],
        "artifact_paths": [str(path)],
        "artifact_descriptors": [
            artifact_output_descriptor(str(path), role=ARTIFACT_ROLE_SOURCE, kind="browser_image")
        ],
        "images": [
            {
                "local_path": str(path),
                "artifact_path": str(path),
                "source": "rendered_screenshot_crop",
                "source_screenshot_path": screenshot_path,
                "source_url": crop_candidate.get("url"),
                "page_url": page_url,
                **({"captured_page_url": output["page_url"]} if output.get("page_url") else {}),
                "width": cropped.width,
                "height": cropped.height,
                "format": "png",
                "bytes": len(buffer.getvalue()),
            }
        ],
        "saved_count": 1,
        "candidate_count": 1,
        "source_record_collections": [
            {"path": ["images"], "identity_fields": ["local_path"], "observed_url_fields": ["captured_page_url"]}
        ],
        "rendered_recovery": {
            "source": "rendered_screenshot_crop",
            "page_url": page_url,
            "initial_screenshot_path": screenshot_path,
        },
    }
    return ToolResult(
        f"rendered-image-crop-{uuid4().hex}",
        "browser_image_collect",
        "completed",
        crop_output,
        None,
    )


def _invoke_tool_for_rendered_image_recovery(
    *,
    tool_registry: ToolRegistry,
    runtime_store: object | None,
    principal_id: str,
    capsule_id: str | None,
    tool_name: str,
    arguments: Mapping[str, object],
) -> tuple[ToolInvocation, ToolResult, float]:
    invocation = ToolInvocation(
        invocation_id=f"rendered-image-recovery-{tool_name}-{uuid4().hex}",
        tool_name=tool_name,
        arguments=dict(arguments),
        principal_id=principal_id,
        capsule_id=capsule_id,
    )
    started_at = time.perf_counter()
    try:
        from nullion.langchain_adapters import invoke_scoped_tool

        result = invoke_scoped_tool(invocation, tool_registry=tool_registry, policy_store=runtime_store)
    except KeyError as exc:
        result = ToolResult(
            invocation_id=invocation.invocation_id,
            tool_name=invocation.tool_name,
            status="failed",
            output={"reason": "unknown_tool", "requested_tool_name": invocation.tool_name},
            error=str(exc),
        )
    return invocation, result, (time.perf_counter() - started_at) * 1000


def _rendered_browser_image_collect_recovery(
    *,
    invocation: ToolInvocation,
    result: ToolResult,
    tool_registry: ToolRegistry,
    runtime_store: object | None,
    principal_id: str,
    emit_tool_activity: Callable[[ToolResult], None],
) -> tuple[list[tuple[ToolInvocation, ToolResult, float]], ToolResult | None]:
    from nullion.agent_turn.approvals import _requires_approval
    from nullion.tools import tool_execution_cancelled

    if not _browser_image_collect_needs_rendered_recovery(invocation, result) or tool_execution_cancelled():
        return [], None
    for required_tool in ("browser_navigate", "browser_run_js", "browser_image_collect"):
        try:
            tool_registry.get_spec(required_tool)
        except KeyError:
            return [], None

    page_url = str(invocation.arguments.get("page_url") or "").strip()
    recovery_results: list[tuple[ToolInvocation, ToolResult, float]] = []

    navigate_invocation, navigate_result, navigate_ms = _invoke_tool_for_rendered_image_recovery(
        tool_registry=tool_registry,
        runtime_store=runtime_store,
        principal_id=principal_id,
        capsule_id=invocation.capsule_id,
        tool_name="browser_navigate",
        arguments={"url": page_url},
    )
    recovery_results.append((navigate_invocation, navigate_result, navigate_ms))
    emit_tool_activity(navigate_result)
    if tool_execution_cancelled() or normalize_tool_status(navigate_result.status) != "completed":
        return recovery_results, None

    js_invocation, js_result, js_ms = _invoke_tool_for_rendered_image_recovery(
        tool_registry=tool_registry,
        runtime_store=runtime_store,
        principal_id=principal_id,
        capsule_id=invocation.capsule_id,
        tool_name="browser_run_js",
        arguments={"script": _RENDERED_IMAGE_URL_EXTRACTION_SCRIPT},
    )
    recovery_results.append((js_invocation, js_result, js_ms))
    emit_tool_activity(js_result)
    if tool_execution_cancelled() or normalize_tool_status(js_result.status) != "completed":
        return recovery_results, None

    rendered_image_urls = _rendered_image_urls_from_browser_result(js_result)
    collect_result: ToolResult | None = None
    if rendered_image_urls:
        collect_arguments = {
            "image_urls": rendered_image_urls,
            "max_images": invocation.arguments.get("max_images"),
            "output_stem": invocation.arguments.get("output_stem"),
            "quality_profile": invocation.arguments.get("quality_profile"),
        }
        collect_invocation, collect_result, collect_ms = _invoke_tool_for_rendered_image_recovery(
            tool_registry=tool_registry,
            runtime_store=runtime_store,
            principal_id=principal_id,
            capsule_id=invocation.capsule_id,
            tool_name="browser_image_collect",
            arguments={key: value for key, value in collect_arguments.items() if value is not None},
        )
        recovery_results.append((collect_invocation, collect_result, collect_ms))
        emit_tool_activity(collect_result)
        if tool_execution_cancelled() or _requires_approval(collect_result):
            return recovery_results, None
        if normalize_tool_status(collect_result.status) == "completed":
            if isinstance(collect_result.output, dict):
                collect_result.output.setdefault(
                    "rendered_recovery",
                    {
                        "source": "browser_rendered_dom",
                        "page_url": page_url,
                        "rendered_image_url_count": len(rendered_image_urls),
                        "initial_error": result.error,
                    },
                )
            return recovery_results, collect_result

    try:
        tool_registry.get_spec("browser_screenshot")
    except KeyError:
        return recovery_results, None
    crop_candidates = _rendered_image_crop_candidates_from_browser_result(js_result)
    if not crop_candidates:
        return recovery_results, None
    screenshot_invocation, screenshot_result, screenshot_ms = _invoke_tool_for_rendered_image_recovery(
        tool_registry=tool_registry,
        runtime_store=runtime_store,
        principal_id=principal_id,
        capsule_id=invocation.capsule_id,
        tool_name="browser_screenshot",
        arguments={"mode": "viewport"},
    )
    recovery_results.append((screenshot_invocation, screenshot_result, screenshot_ms))
    emit_tool_activity(screenshot_result)
    if tool_execution_cancelled() or normalize_tool_status(screenshot_result.status) != "completed":
        return recovery_results, None
    cropped_result = _materialize_rendered_image_crop(
        screenshot_result=screenshot_result,
        crop_candidate=crop_candidates[0],
        principal_id=principal_id,
        output_stem=invocation.arguments.get("output_stem"),
        page_url=page_url,
    )
    if cropped_result is None:
        return recovery_results, None
    recovery_results.append(
        (
            ToolInvocation(
                invocation_id=cropped_result.invocation_id,
                tool_name=cropped_result.tool_name,
                arguments={"source": "rendered_screenshot_crop"},
                principal_id=principal_id,
                capsule_id=invocation.capsule_id,
            ),
            cropped_result,
            0.0,
        )
    )
    emit_tool_activity(cropped_result)
    return recovery_results, cropped_result
