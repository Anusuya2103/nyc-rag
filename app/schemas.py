from pydantic import BaseModel, ConfigDict, Field, field_validator


class AskRequest(BaseModel):
    model_config = ConfigDict(str_strip_whitespace=True)

    q: str = Field(min_length=1, max_length=1000)

    @field_validator("q")
    @classmethod
    def reject_blank_question(cls, value: str) -> str:
        if not value:
            raise ValueError("Question cannot be blank")
        return value


class AskResponse(BaseModel):
    answer: str
    sources: list[str]
    confidence: float = Field(ge=0.0, le=1.0)
