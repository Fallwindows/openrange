from typing import Literal, Optional

from pydantic import BaseModel, ConfigDict, Field, StrictInt, model_validator


class Answer(BaseModel):
    """A carton count, or "unclear". Unclear is never the same as a count of zero."""

    model_config = ConfigDict(extra="forbid")

    kind: Literal["count", "unclear"]
    # Upper bound matches the Postgres int4 column, so oversized counts are a 422, not a 500.
    count: Optional[StrictInt] = Field(default=None, ge=0, le=2_147_483_647)

    @model_validator(mode="after")
    def _shape(self) -> "Answer":
        if self.kind == "count" and self.count is None:
            raise ValueError('count is required when kind is "count"')
        if self.kind == "unclear" and self.count is not None:
            raise ValueError('an "unclear" answer must not include a count (unclear is not zero)')
        return self

    def as_dict(self) -> dict:
        if self.kind == "count":
            return {"kind": "count", "count": self.count}
        return {"kind": "unclear"}


class SubmitBody(BaseModel):
    model_config = ConfigDict(extra="forbid")
    answer: Answer


class ObserveBody(BaseModel):
    model_config = ConfigDict(extra="forbid")
    answer: Answer


class DecisionBody(BaseModel):
    model_config = ConfigDict(extra="forbid")

    decision: Literal["approve", "return"]
    # For "approve": the final answer. If omitted, the worker's answer is approved as-is.
    final_answer: Optional[Answer] = None

    @model_validator(mode="after")
    def _shape(self) -> "DecisionBody":
        if self.decision == "return" and self.final_answer is not None:
            raise ValueError('"return" must not include a final_answer')
        return self
