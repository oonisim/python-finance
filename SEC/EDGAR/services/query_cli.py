"""Execute a trusted single SELECT through a configured query provider."""
import argparse
import json

from services.database import create_query_service


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--provider", choices=["duckdb", "athena"], required=True)
    p.add_argument("--db", help="DuckDB database file")
    p.add_argument("--database", help="Athena logical database")
    p.add_argument("--workgroup", help="Athena workgroup")
    p.add_argument("--output-location", help="Athena S3 results location; optional if workgroup configures it")
    p.add_argument("--region-name")
    p.add_argument("--sql", required=True, help="trusted single SELECT statement")
    args = p.parse_args()
    if args.provider == "duckdb":
        if not args.db:
            p.error("--db required for DuckDB")
        config = {"path": args.db, "read_only": True}
    else:
        if not args.database or not args.workgroup:
            p.error("--database and --workgroup required for Athena")
        config = {"database": args.database, "workgroup": args.workgroup,
                  "output_location": args.output_location, "region_name": args.region_name}
    service = create_query_service(args.provider, **config)
    try:
        result = service.query(args.sql)
        print(json.dumps({"columns": result.columns, "rows": result.rows}))
    finally:
        service.close()


if __name__ == "__main__":
    main()
