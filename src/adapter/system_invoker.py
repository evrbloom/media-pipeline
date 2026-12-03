from dataclasses import dataclass
import os
import subprocess
from typing import Optional, Sequence, Union

from utils.config import BaseConfig
from utils.logger import setup_logger

logger = setup_logger(
    name="SystemInvoker",
    log_file=os.path.join(BaseConfig.LOCAL_BASE_DIR, "logs", "system_invoker.log"),
)


def _coerce_text(value: Union[str, bytes, None]) -> str:
    if value is None:
        return ""
    if isinstance(value, bytes):
        return value.decode("utf-8", errors="replace")
    return str(value)


@dataclass(frozen=True)
class CommandResult:
    command: Union[Sequence[str], str]
    returncode: Optional[int]
    stdout: str = ""
    stderr: str = ""
    timed_out: bool = False
    exception: Optional[str] = None

    @property
    def ok(self) -> bool:
        return self.returncode == 0 and not self.timed_out and self.exception is None


class SystemInvoker:
    @staticmethod
    def run_command(command, *, timeout: Optional[float] = None) -> CommandResult:
        logger.info("External command started")
        try:
            completed = subprocess.run(
                command,
                text=True,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                timeout=timeout,
                check=False,
            )
            result = CommandResult(
                command=command,
                returncode=completed.returncode,
                stdout=_coerce_text(completed.stdout),
                stderr=_coerce_text(completed.stderr),
                timed_out=False,
                exception=None,
            )
            if result.ok:
                logger.info("External command succeeded (rc=0)")
            else:
                logger.error("External command failed (rc=%s)", result.returncode)
            return result
        except subprocess.TimeoutExpired as exc:
            logger.error("External command timed out")
            return CommandResult(
                command=command,
                returncode=None,
                stdout=_coerce_text(exc.stdout),
                stderr=_coerce_text(exc.stderr),
                timed_out=True,
                exception=str(exc),
            )
        except Exception as exc:
            logger.error("External command could not complete")
            return CommandResult(
                command=command,
                returncode=None,
                stdout="",
                stderr="",
                timed_out=False,
                exception=f"{type(exc).__name__}: {exc}",
            )

    @classmethod
    def system_invoke(cls, command, *, timeout: Optional[float] = None) -> bool:
        return cls.run_command(command, timeout=timeout).ok

    @classmethod
    def system_invoke_result(cls, command, *, timeout: Optional[float] = None):
        result = cls.run_command(command, timeout=timeout)
        if not result.ok:
            return None
        return subprocess.CompletedProcess(
            args=command,
            returncode=result.returncode,
            stdout=result.stdout,
            stderr=result.stderr,
        )
