class BeemError(Exception):
    """Base exception for Beem API errors."""


class BeemAuthError(BeemError):
    """Authentication failed or the access token is invalid."""


class BeemConnectionError(BeemError):
    """The Beem service or network is unavailable."""


class BeemRateLimitError(BeemConnectionError):
    """The Beem API temporarily rejected a request because of rate limiting.

    ``retry_after`` is the number of seconds to wait before retrying, when known.
    """

    def __init__(self, message: str, retry_after: float | None = None) -> None:
        super().__init__(message)
        self.retry_after = retry_after


class BeemDeviceTimeoutError(BeemConnectionError):
    """The Beem device did not answer the cloud in time (HTTP 424)."""


class BeemAPIError(BeemError):
    """The Beem API returned an unexpected response.

    ``api_message`` is Beem's own explanation when the error body carries one
    (``title`` and ``details``, in the user's language), for example
    ``"Certaines périodes se chevauchent : ..."``; otherwise None.
    """

    def __init__(
        self, message: str, status: int | None = None, api_message: str | None = None
    ) -> None:
        super().__init__(message)
        self.status = status
        self.api_message = api_message
