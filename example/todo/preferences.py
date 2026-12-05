"""The application's preferences, kept with the pref library, and the default location of the database file."""

from pathlib import Path

from attr import attrib, attrs
from platformdirs import user_data_path
from pref import Pref

from .constants import APPLICATION_AUTHOR, APPLICATION_NAME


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
    notifications = attrib(default=True, type=bool, converter=bool)  # False to use S3 only and find other computers' changes by polling

    def database_path(self) -> Path:
        """The local database file: the one named, or the default for the list."""
        return Path(self.database_file) if self.database_file else default_database_file(self.list_name)

    def profile_name(self) -> str | None:
        """The AWS profile as dsqlite and awsimple take it: None for the default credentials."""
        return self.aws_profile or None


def load_preferences(config_dir: Path | None = None) -> TodoPreferences:
    """The stored preferences. ``config_dir`` replaces the per-user configuration directory (used for testing)."""
    return TodoPreferences(APPLICATION_NAME, APPLICATION_AUTHOR, config_dir=config_dir)
