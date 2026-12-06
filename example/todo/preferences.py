"""The application's preferences, kept with the pref library, and the default location of the database file."""

from pathlib import Path

from attr import attrib, attrs
from platformdirs import user_data_path
from pref import Pref

from .constants import APPLICATION_AUTHOR, APPLICATION_NAME, DEFAULT_POLL_S


def default_database_file(list_name: str) -> Path:
    """The database of a list when the preferences name no file: in the per-user data directory of this platform."""
    return user_data_path(APPLICATION_NAME, APPLICATION_AUTHOR) / f"{list_name}.sqlite"


@attrs
class TodoPreferences(Pref):
    """
    The application's preferences. pref keeps them in a SQLite file in the per-user configuration directory, and
    writes an attribute there when it is assigned to.
    """

    bucket = attrib(default="", type=str)  # the S3 bucket, the same on every computer
    list_name = attrib(default="todo", type=str)  # the name of the list in the bucket, so one bucket can hold several lists
    database_file = attrib(default="", type=str)  # the local database; empty for default_database_file()
    aws_profile = attrib(default="", type=str)  # empty for the default credentials
    # Seconds between looking for other computers' changes when no notification arrives. Each look costs S3 requests.
    poll_s = attrib(default=DEFAULT_POLL_S, type=int)
    poll_unit = attrib(default="seconds", type=str)  # the unit the user entered it in (a key of POLL_UNITS), to show it in again

    # Where the user has put the windows and how wide the columns are, as the widgets module saves them. They are
    # restored when the application starts, so it looks as it did when it was last used.
    window_geometry = attrib(default="", type=str)
    window_tab = attrib(default=0, type=int)  # the tab that is shown
    items_columns = attrib(default="", type=str)
    usage_columns = attrib(default="", type=str)
    log_columns = attrib(default="", type=str)
    history_geometry = attrib(default="", type=str)
    history_columns = attrib(default="", type=str)

    def database_path(self) -> Path:
        """The local database file: the one named, or the default for the list."""
        return Path(self.database_file) if self.database_file else default_database_file(self.list_name)

    def session_settings(self) -> tuple[str, str, Path, str]:
        """What a Session is opened with for as long as it lasts: a change of any of these needs a new one. The poll interval is not one of them."""
        return (self.bucket, self.list_name, self.database_path(), self.aws_profile)

    def profile_name(self) -> str | None:
        """The AWS profile as dsqlite and awsimple take it: None for the default credentials."""
        return self.aws_profile or None


def load_preferences(config_dir: Path | None = None) -> TodoPreferences:
    """The stored preferences. ``config_dir`` replaces the per-user configuration directory (used for testing)."""
    return TodoPreferences(APPLICATION_NAME, APPLICATION_AUTHOR, config_dir=config_dir)
