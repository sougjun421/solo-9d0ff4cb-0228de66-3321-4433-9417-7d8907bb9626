"""Domain errors mapped to HTTP responses by the API layer."""

from __future__ import annotations


class ServiceError(Exception):
    status_code = 500
    code = "internal_error"

    def __init__(self, message: str) -> None:
        super().__init__(message)
        self.message = message


class InvalidRequest(ServiceError):
    status_code = 400
    code = "invalid_request"


class NotFound(ServiceError):
    status_code = 404
    code = "not_found"


class Conflict(ServiceError):
    status_code = 409
    code = "conflict"


class StaleCredential(Conflict):
    code = "stale_credential"


class PayloadTooLarge(ServiceError):
    status_code = 413
    code = "payload_too_large"
