"""Безопасное представление ошибок запроса в HTTP и OpenAPI."""

from fastapi import Request, status
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from pydantic import BaseModel, ConfigDict

ERROR_MESSAGES = {
    "extra_forbidden": "Дополнительные поля не допускаются",
    "greater_than": "Значение должно быть положительным",
    "int_type": "Ожидается целое число",
    "json_invalid": "Некорректный JSON",
    "less_than_equal": "Значение превышает допустимый максимум",
    "literal_error": "Недопустимое значение",
    "missing": "Обязательное поле отсутствует",
    "string_pattern_mismatch": "Некорректный формат идентификатора",
    "invalid_request": "Некорректные данные запроса",
}
FIELD_LOCATIONS = {
    ("body", "amount_minor"): ("body", "amount_minor"),
    ("body", "currency"): ("body", "currency"),
    ("path", "order_id"): ("path", "order_id"),
}


class ValidationIssue(BaseModel):
    model_config = ConfigDict(extra="forbid")

    loc: list[str]
    msg: str
    type: str


class ValidationResponse(BaseModel):
    model_config = ConfigDict(extra="forbid")

    detail: list[ValidationIssue]


async def validation_error(_: Request, error: RequestValidationError) -> JSONResponse:
    issues = []
    for entry in error.errors():
        code = entry["type"]
        if code not in ERROR_MESSAGES:
            code = "invalid_request"
        # У дополнительных полей путь содержит имя, присланное клиентом.
        location = FIELD_LOCATIONS.get(tuple(entry["loc"]), ("body",))
        issues.append(
            ValidationIssue(loc=list(location), msg=ERROR_MESSAGES[code], type=code)
        )
    return JSONResponse(
        status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
        content=ValidationResponse(detail=issues).model_dump(),
    )
