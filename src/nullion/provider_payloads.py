"""Typed JSON envelopes for search and connector responses."""

from typing import Annotated, Any

from pydantic import AliasPath, BaseModel, Field, StringConstraints, TypeAdapter, ValidationError

NonblankText = Annotated[str, StringConstraints(strict=True, strip_whitespace=True, min_length=1)]


class BraveResults(BaseModel):
    rows: list[Any] = Field(default_factory=list, validation_alias=AliasPath("web", "results"))


class GoogleResults(BaseModel):
    rows: list[Any] = Field(default_factory=list, validation_alias="items")


class SearchResults(BaseModel):
    rows: list[Any] = Field(default_factory=list, validation_alias="results")


class SearchHit(BaseModel):
    title: NonblankText
    url: NonblankText
    snippet: Any = ""

    def projection(self):
        return {"title": self.title, "url": self.url,
                "snippet": self.snippet.strip() if isinstance(self.snippet, str) else ""}


class BraveHit(SearchHit):
    snippet: Any = Field(default="", validation_alias="description")


class GoogleHit(SearchHit):
    url: NonblankText = Field(validation_alias="link")


class DatedHit(SearchHit):
    date: Any = None

    def projection(self):
        result = super().projection()
        if isinstance(self.date, str) and self.date:
            result["date"] = self.date
        return result


def project_search_response(payload, *, envelope, hit, limit):
    try:
        rows = envelope.model_validate(payload, strict=True).rows
    except ValidationError:
        return []
    records = []
    for row in rows:
        try:
            record = hit.model_validate(row, strict=True)
        except ValidationError:
            continue
        records.append(record.projection())
        if len(records) == limit:
            break
    return records


class EmailResults(BaseModel):
    rows: list[Any] = Field(validation_alias="results")


class EmailMessages(BaseModel):
    rows: list[Any] = Field(validation_alias="messages")


class EmailItems(BaseModel):
    rows: list[Any] = Field(validation_alias="items")


class EmailData(BaseModel):
    rows: list[Any] = Field(validation_alias="data")


_EmailSearchResponse = TypeAdapter(
    Annotated[EmailResults | EmailMessages | EmailItems | EmailData, Field(union_mode="left_to_right")]
)


def project_custom_email_search(payload):
    """Read the supported connector envelopes in their established priority."""
    try:
        result = _EmailSearchResponse.validate_python(payload, strict=True)
    except ValidationError:
        raise RuntimeError("custom_api_provider returned no results list") from None
    return [row for row in result.rows if isinstance(row, dict)]
