"""Compose the screening application with a local capable provider."""
from services.database import create_screen_store
from screening.screener import parse_args, run


def main(argv=None):
    args = parse_args(argv)
    args.db.parent.mkdir(parents=True, exist_ok=True)
    store = create_screen_store("duckdb", path=args.db)
    try:
        return run(args, store)
    finally:
        store.close()


if __name__ == "__main__":
    main()
