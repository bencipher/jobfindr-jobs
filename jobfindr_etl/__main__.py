"""Module entrypoint (`python -m jobfindr_etl`)."""

from .cli import main

if __name__ == "__main__":
    raise SystemExit(main())
