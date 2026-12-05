"""The application: logging, the preferences of the first run, the window and the system tray icon."""

import sys
from collections.abc import Callable

from PySide6.QtCore import QPointF, Qt
from PySide6.QtGui import QAction, QColor, QIcon, QPainter, QPen, QPixmap
from PySide6.QtWidgets import QApplication, QDialog, QMenu, QSystemTrayIcon

from .constants import APPLICATION_TITLE
from .dialogs import PreferencesDialog
from .logs import init_logging
from .preferences import load_preferences
from .window import TodoWindow


def make_icon() -> QIcon:
    """A check mark, drawn here so the example needs no image file."""
    pixmap = QPixmap(64, 64)
    pixmap.fill(Qt.GlobalColor.transparent)
    painter = QPainter(pixmap)
    painter.setRenderHint(QPainter.RenderHint.Antialiasing)
    painter.setBrush(QColor("#2e7d32"))
    painter.setPen(Qt.PenStyle.NoPen)
    painter.drawRoundedRect(4, 4, 56, 56, 12, 12)
    painter.setPen(QPen(QColor("white"), 7, Qt.PenStyle.SolidLine, Qt.PenCapStyle.RoundCap, Qt.PenJoinStyle.RoundJoin))
    painter.drawPolyline([QPointF(17, 33), QPointF(28, 44), QPointF(47, 21)])
    painter.end()
    return QIcon(pixmap)


def make_tray(icon: QIcon, window: TodoWindow, quit_application: Callable[[], None]) -> QSystemTrayIcon:
    """The system tray icon: a click shows or hides the window, and its menu has the rest, Quit included."""
    tray = QSystemTrayIcon(icon)
    tray.setToolTip(APPLICATION_TITLE)
    menu = QMenu()
    for label, action in (("Show / hide", window.toggle_visible), ("Add item", window.add), ("Preferences", window.preferences), ("Quit", quit_application)):
        menu_action = QAction(label, menu)
        menu_action.triggered.connect(action)
        menu.addAction(menu_action)
    tray.setContextMenu(menu)
    tray.activated.connect(lambda reason: window.toggle_visible() if reason == QSystemTrayIcon.ActivationReason.Trigger else None)
    return tray


def main() -> int:
    """Run the application until Quit. Returns the exit code."""
    init_logging()
    app = QApplication(sys.argv[:1])
    app.setQuitOnLastWindowClosed(False)  # the application lives in the system tray

    preferences = load_preferences()
    if not preferences.bucket and PreferencesDialog(None, preferences).exec() != QDialog.DialogCode.Accepted:
        return 0  # first run, and no bucket was given

    icon = make_icon()
    window = TodoWindow(preferences, icon)
    try:
        tray = make_tray(icon, window, app.quit)
        tray.show()
        window.show()
        return app.exec()
    finally:
        window.close_session()
