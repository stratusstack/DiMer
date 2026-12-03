"""DiMer command-line data diff utility.

Where to look:
  app.py        the flow — steps 1-4 and the comparison loop
  decisions.py  the rules — which questions apply, which algorithm runs
  prompts.py    question wording and input validation
  display.py    result and summary formatting
  sources.py    supported sources, .env checks, connecting
  saving.py     saving a run to the history database
  console.py    logging setup and colours
"""

from dimer.cli.app import main

__all__ = ["main"]
