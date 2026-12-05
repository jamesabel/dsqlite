"""Run the application: ``python -m example.todo``."""

import sys

from ismain import is_main

from .app import main

if is_main():
    sys.exit(main())
