"""Logging with Balsa, to a log file and never to stdout or stderr."""

import logging
import sys
from pathlib import Path
from types import TracebackType

from balsa import Balsa
from PySide6.QtCore import QMessageLogContext, QtMsgType, qInstallMessageHandler

from .constants import APPLICATION_AUTHOR, APPLICATION_NAME

log = logging.getLogger(APPLICATION_NAME)

QT_LOG_LEVELS = {
    QtMsgType.QtDebugMsg: logging.DEBUG,
    QtMsgType.QtInfoMsg: logging.INFO,
    QtMsgType.QtWarningMsg: logging.WARNING,
    QtMsgType.QtCriticalMsg: logging.ERROR,
    QtMsgType.QtFatalMsg: logging.CRITICAL,
}


def log_qt_message(message_type: QtMsgType, context: QMessageLogContext, message: str) -> None:
    """Qt's own messages, which Qt would otherwise write to stderr."""
    log.log(QT_LOG_LEVELS[message_type], f"Qt: {message}")


def log_uncaught_exception(exception_type: type[BaseException], exception: BaseException, traceback: TracebackType | None) -> None:
    """An exception nothing caught (for one raised in a Qt slot, Qt carries on), which Python would otherwise write to stderr."""
    log.error(f"{exception_type.__name__}: {exception}", exc_info=(exception_type, exception, traceback))


def init_logging(log_directory: Path | None = None) -> Balsa:
    """
    Log with Balsa, and write nothing to stdout or stderr: a GUI application has no console, and writing to one
    that is not there can fail.

    Balsa's GUI mode logs to a file (by default in the per-user log directory), shows an error in a dialog box, and
    sends whatever Python code still writes to stdout or stderr to the log. Qt's messages and uncaught exceptions
    do not go through Python's stdout and stderr objects, so they are sent to the log here.
    """
    balsa = Balsa(APPLICATION_NAME, APPLICATION_AUTHOR, gui=True, log_directory=log_directory)
    balsa.init_logger()
    qInstallMessageHandler(log_qt_message)
    sys.excepthook = log_uncaught_exception
    return balsa
