"""Bounded OpenAI calls and fixed error summaries; no exception bodies are logged."""

import logging
import math
import os

from modules.pipeline_types import TaskResult

try:
    import openai as sdk
except ImportError:  # Optional for explicitly injected offline substitutes.
    sdk = None


class ModelCallError(Exception):
    def __init__(self, result: TaskResult):
        self.result = result
        super().__init__(result.error_message)


def _configuration_error() -> ModelCallError:
    return ModelCallError(
        TaskResult.non_retryable(
            "ModelConfigurationError",
            "Model client configuration is missing or invalid; manual review required.",
        )
    )


def _positive_timeout(value) -> float:
    try:
        if isinstance(value, bool):
            raise ValueError
        timeout = float(value)
        if not math.isfinite(timeout) or timeout <= 0:
            raise ValueError
    except (TypeError, ValueError, OverflowError):
        raise _configuration_error() from None
    return timeout


def _is_sdk_error(exc, name: str) -> bool:
    error_class = getattr(sdk, name, None)
    return isinstance(error_class, type) and isinstance(exc, error_class)


def _classify_error(exc: Exception) -> TaskResult:
    # Do not stringify the exception or inspect/log body, headers, URL or request.
    if _is_sdk_error(exc, "APITimeoutError") or isinstance(exc, TimeoutError):
        return TaskResult.retryable("ModelTimeout", "Model HTTP request timed out.")
    if _is_sdk_error(exc, "APIConnectionError") or isinstance(exc, ConnectionError):
        return TaskResult.retryable("ModelConnectionError", "Model connection failed.")
    if _is_sdk_error(exc, "APIResponseValidationError"):
        return TaskResult.retryable(
            "ModelResponseInvalid", "Model response did not satisfy the SDK contract."
        )
    if _is_sdk_error(exc, "APIStatusError"):
        status = getattr(exc, "status_code", None)
        if status in (401, 403):
            return TaskResult.non_retryable(
                "ModelAccessDenied",
                "Model authentication or permission denied; manual review required.",
            )
        if status in (400, 404, 405, 413, 415, 422):
            return TaskResult.non_retryable(
                "ModelRequestRejected",
                "Model request is not recoverable without correction; manual review required.",
            )
        if status in (408, 409, 429) or (isinstance(status, int) and 500 <= status <= 599):
            return TaskResult.retryable(
                "ModelTemporaryFailure", "Model service temporarily unavailable or rate limited."
            )
        return TaskResult.retryable(
            "ModelStatusUnknown", "Model service returned an unclassified HTTP failure."
        )
    if isinstance(exc, (TypeError, ValueError)):
        return _configuration_error().result
    return TaskResult.retryable("ModelUnexpectedError", "Model invocation failed unexpectedly.")


def request_translation(payload, *, policy, model, timeout_seconds, client=None) -> str:
    timeout = _positive_timeout(timeout_seconds)
    if not isinstance(model, str) or not model.strip():
        raise _configuration_error()

    owns_client = client is None
    if owns_client:
        api_key = os.getenv("OPENAI_API_KEY")
        if sdk is None or not isinstance(api_key, str) or not api_key.strip():
            raise _configuration_error()
        try:
            client = sdk.OpenAI(api_key=api_key, timeout=timeout, max_retries=0)
        except Exception:
            raise _configuration_error() from None
    else:
        # Real injected SDK clients receive the same policy. Minimal clients without
        # with_options are offline substitutes, not transport-budget evidence.
        with_options = getattr(client, "with_options", None)
        if callable(with_options):
            try:
                client = with_options(timeout=timeout, max_retries=0)
            except Exception:
                raise _configuration_error() from None

    try:
        # v1.59.6 emits request/response diagnostics from this logger. Keep those
        # payloads out of logs even when OPENAI_LOG enables SDK debug output.
        logging.getLogger("openai._base_client").setLevel(logging.CRITICAL + 1)
        completion = client.chat.completions.create(
            model=model.strip(),
            messages=policy.translation_messages(payload),
            temperature=0.7,
            max_tokens=2000,
            timeout=timeout,
        )
        try:
            content = completion.choices[0].message.content
        except (AttributeError, IndexError, TypeError):
            raise ModelCallError(
                TaskResult.retryable(
                    "ModelResponseInvalid",
                    "Model response did not contain expected completion content.",
                )
            ) from None
        return content.strip() if isinstance(content, str) else ""
    except ModelCallError:
        raise
    except Exception as exc:
        raise ModelCallError(_classify_error(exc)) from None
    finally:
        if owns_client:
            try:
                client.close()
            except Exception:
                pass  # Cleanup must not repeat a completed request or expose details.
