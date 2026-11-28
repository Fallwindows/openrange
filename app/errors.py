class AppError(Exception):
    """A domain error that maps directly to an HTTP response."""

    def __init__(self, status: int, code: str, message: str):
        super().__init__(message)
        self.status = status
        self.code = code
        self.message = message


def not_found(code: str, message: str) -> AppError:
    return AppError(404, code, message)


def forbidden(code: str, message: str) -> AppError:
    return AppError(403, code, message)


def conflict(code: str, message: str) -> AppError:
    return AppError(409, code, message)
