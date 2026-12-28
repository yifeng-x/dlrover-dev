class ValidationError(ValueError):
    """A diagnostic constructed from fixed messages, never raw input."""


class StoreUnavailable(RuntimeError):
    """Transient storage failure, safe to translate to an HTTP 503."""
