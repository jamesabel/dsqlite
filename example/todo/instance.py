"""One running instance of the application per user of a computer: starting it again shows the one that is running."""

from PySide6.QtCore import QObject, Signal
from PySide6.QtNetwork import QLocalServer, QLocalSocket

from .constants import APPLICATION_AUTHOR, APPLICATION_NAME

# The local socket (a named pipe on Windows) that the running instance listens on. It has the user's name in it: each
# user of the computer has their own preferences and database, and so their own instance.
INSTANCE_NAME = f"{APPLICATION_NAME}-{APPLICATION_AUTHOR}"
CONNECT_MS = 500  # how long to wait for a running instance to answer


class SingleInstance(QObject):
    """
    Finds out whether this is the only running instance, and if it is, hears of later ones.

    Creating it tries to reach an instance that is already running. If one answers, that instance is told to show its
    window and ``is_first`` is False: the caller should end. If none does, ``is_first`` is True and this instance
    listens from now on: ``activated`` is emitted each time the application is started again.

    Two processes can not both hold the same data safely here: they would write the same preferences, and sync the
    same database twice.

    :param name: the name of the local socket, the same in every instance (the default is per application and user)
    """

    activated = Signal()  # another instance was started, and has ended in favour of this one

    def __init__(self, name: str = INSTANCE_NAME) -> None:
        super().__init__()
        self._server = QLocalServer(self)
        running = QLocalSocket()
        running.connectToServer(name)
        self.is_first = not running.waitForConnected(CONNECT_MS)
        if self.is_first:
            # On Unix a socket file can be left behind by an instance that did not end cleanly, which nothing answers.
            QLocalServer.removeServer(name)
            self._server.newConnection.connect(self._started_again)
            self._server.listen(name)
        else:
            running.disconnectFromServer()  # connecting was the message

    def _started_again(self) -> None:
        """Another instance has connected, which is all it does: tell the application."""
        while (connection := self._server.nextPendingConnection()) is not None:
            connection.deleteLater()
            self.activated.emit()

    def close(self) -> None:
        """Stop listening, so that the next start of the application is the first again."""
        self._server.close()
