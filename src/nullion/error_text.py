"""What a person reads when something failed. The program's own words stay in the log."""
import dis
import logging
from pathlib import Path

logger = logging.getLogger(__name__)
_OWN_CODE = str(Path(__file__).resolve().parent)
UNEXPECTED_ERROR = "That did not work because of an unexpected error. The details are in the log."


def shown_error(exc: BaseException, plain: str = UNEXPECTED_ERROR) -> str:
    """Return the sentence Nullion wrote for this error, or a plain one for an error it did not expect.

    Nullion's own checks say what is wrong in a `raise` of their own. Anything else, such as a refused file or a
    wrong type, comes from Python or a library and can name paths, addresses and code.
    """
    if _raised_on_purpose(exc) and str(exc):
        return str(exc)
    logger.error("A request failed: %s", plain, exc_info=(type(exc), exc, exc.__traceback__))
    return plain


def is_model_provider_error(exc: BaseException) -> bool:
    """True for an answer of the model provider, such as a wrong key or no credit. Only the person can fix those."""
    return type(exc).__module__.partition(".")[0] in {"openai", "anthropic"}


def _raised_on_purpose(exc: BaseException) -> bool:
    step = exc.__traceback__
    while step is not None and step.tb_next is not None:
        step = step.tb_next
    if step is None or isinstance(exc, KeyError):  # A KeyError only names what is missing.
        return False
    code = step.tb_frame.f_code
    return (str(Path(code.co_filename).resolve()).startswith(_OWN_CODE)
            and dis.opname[code.co_code[step.tb_lasti]] == "RAISE_VARARGS")
