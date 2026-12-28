"""Quick checks for the stage rules at the top of docs/architecture.md.

Each check lists today's exceptions by name. A new exception fails, and so does
one that was fixed but is still listed, so the lists can only get shorter.
These read the source and run nothing.
"""
import ast
from functools import lru_cache
from pathlib import Path
import re

ROOT = Path(__file__).resolve().parents[1]
SOURCE = ROOT / "src" / "nullion"
WRITERS = ("agent_turn/writer.py", "page_answer.py", "llama_research_writer.py")
REVIEW = ("page_answer.py", "item_values.py", "research_item_review.py", "agent_turn/completion.py")
PRESENTATION = ("research_presentation.py", "response_sanitizer.py", "messaging_adapters.py")
RUNS_TOOLS = {"invoke_scoped_tool", "invoke_tool_with_boundary_policy"}


@lru_cache(maxsize=None)
def tree(name):
    return ast.parse((SOURCE / name).read_text(encoding="utf-8"))


def research_files():
    """The search pipeline's own modules."""
    return sorted(str(path.relative_to(SOURCE)) for path in (
        *(SOURCE / "agent_turn").glob("*.py"), *SOURCE.glob("research_*.py"), SOURCE / "request_outcomes.py",
        SOURCE / "llama_research_writer.py", SOURCE / "page_answer.py", SOURCE / "item_values.py", SOURCE / "source_context_projection.py",
        SOURCE / "retained_work_context.py", SOURCE / "search_coverage.py", SOURCE / "evidence_alignment.py"))


def calls(name):
    """Every call in a file as (receiver, function name)."""
    for node in ast.walk(tree(name)):
        if isinstance(node, ast.Call):
            target = node.func
            if isinstance(target, ast.Attribute):
                yield ast.unparse(target.value), target.attr
            elif isinstance(target, ast.Name):
                yield "", target.id


def within(module, packages):
    return any(module == package or module.startswith(package + ".") for package in packages)


def runs_a_tool(name):
    return any(called in RUNS_TOOLS or called == "invoke" and "registry" in receiver for receiver, called in calls(name))


def calls_a_model(name):
    return any(called == "create" and receiver.split(".")[-1].endswith("client") for receiver, called in calls(name))


def imported(name):
    package = ("nullion." + name.removesuffix(".py").replace("/", ".")).split(".")[:-1]
    for node in ast.walk(tree(name)):
        if isinstance(node, ast.Import):
            yield from (alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom):
            base = package[:len(package) - node.level + 1] if node.level else []
            module = ".".join([*base, *filter(None, [node.module])])
            yield module
            yield from (f"{module}.{alias.name}" for alias in node.names)


def strings(name):
    """String values a program can use, without docstrings."""
    docs = {id(node.body[0].value) for node in ast.walk(tree(name))
            if isinstance(node, (ast.Module, ast.ClassDef, ast.FunctionDef, ast.AsyncFunctionDef))
            and node.body and isinstance(node.body[0], ast.Expr)}
    return (node.value for node in ast.walk(tree(name))
            if isinstance(node, ast.Constant) and isinstance(node.value, str) and id(node) not in docs)


def test_only_execution_runs_tools():
    assert {name for name in research_files() if runs_a_tool(name)} == {
        "agent_turn/execution.py",
        "agent_turn/images.py",  # Repeats a failed image step itself.
    }


def test_only_the_provider_step_calls_a_model():
    assert {name for name in research_files() if calls_a_model(name)} == {
        "agent_turn/provider.py",
        "agent_turn/receipts.py",  # Rewrites a final answer that contains raw tool output.
    }


def test_writer_review_and_presentation_do_no_work_of_their_own():
    for name in (*WRITERS, *REVIEW, *PRESENTATION):
        assert not runs_a_tool(name), name
        assert not calls_a_model(name), name


def test_writer_and_review_do_not_load_the_browser_or_a_model_client():
    banned = ("nullion.langchain_adapters", "nullion.model_clients", "nullion.agent_turn.link_lookup",
              "nullion.plugins.browser_plugin.browser_reads", "nullion.plugins.browser_plugin.browser_tools",
              "nullion.plugins.browser_plugin.public_page_reads")
    found = {(name, module) for name in (*WRITERS, *REVIEW) for module in imported(name)
             if within(module, banned)}
    # Only the size limit of one page batch, for the writer's form.
    limit = "nullion.plugins.browser_plugin.browser_reads"
    assert found == {("llama_research_writer.py", limit), ("llama_research_writer.py", limit + ".MAX_PAGE_READ_BATCH")}


def test_presentation_does_not_reach_back_into_the_search():
    found = {(name, module) for name in PRESENTATION for module in imported(name)
             if within(module, ("nullion.agent_turn", "nullion.plugins.browser_plugin", "nullion.model_clients"))}
    assert found == set()


def test_no_site_is_written_into_the_search_code():
    """The plan or the user's settings name a site. Reserved example addresses are fine."""
    domain = re.compile(r"(?<![\w@.-])(?:[a-z0-9-]+\.)+(?:com|org|net|io|tv|gov|edu)\b", re.I)
    found = {(name, match.group().lower()) for name in research_files() for value in strings(name)
             for match in domain.finditer(value)}
    assert {row for row in found if not row[1].endswith(("example.com", "example.org", "example.net"))} == set()


def test_the_stage_table_names_files_that_exist():
    guide = (ROOT / "docs" / "architecture.md").read_text(encoding="utf-8")
    table = [line for line in guide.split("\n## ")[1].splitlines() if re.match(r"\| \d+\. ", line)]
    owners = {name for line in table for name in re.findall(r"`([\w/]+\.py)`", line)}
    assert len(table) == 8 and set((*WRITERS, *PRESENTATION)) <= owners
    assert not [name for name in owners if not (SOURCE / name).is_file()]
