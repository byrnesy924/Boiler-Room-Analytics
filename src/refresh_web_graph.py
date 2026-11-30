"""One command for the web graph: clean → silver → (pull state) → export → publish.

Each step is the same code as its own command (docs/pipeline_map.md has the stage-by-stage
detail); this only runs them in order and stops at the first failure.

    uv run python -m src.refresh_web_graph                       # everything, local fake buckets
    uv run python -m src.refresh_web_graph --skip-clean          # reuse the latest silver run
    uv run python -m src.refresh_web_graph --fresh-communities   # every few months
    uv run python -m src.refresh_web_graph --target s3           # Phase 3 (pulls state first)

Not included: scraping (separate jobs) and the legacy genre download and Graphistry plot
(live APIs; ``src.main`` runs those). Cleaning still writes the legacy cleaned files.
"""

import argparse
import sys

from src import export_web_graph, publish_graph
from src.clean_br_data import clean_data
from src.silver import write_silver_run
from src.silver_quality import QualityError, format_failures
from src.utils.data_loading import PATHS, load_raw_tracklists


def clean_step(raw_source: str) -> bool:
    """Raw → cleaned → silver run (with data-quality checks). False if a critical check failed."""
    df = clean_data(load_raw_tracklists(raw_source), save_visualisation=False)
    try:
        run, written = write_silver_run(df, inputs=[raw_source])
    except QualityError as err:
        print(f"STOP: {err}\n{format_failures(err.results)}", file=sys.stderr)
        return False
    print(f"[clean] silver run={run.run_id} ({'written' if written else 'unchanged, reused'})")
    if warnings := format_failures(run.manifest.get("quality", {}).get("checks", [])):
        print(f"[clean] quality warnings:\n{warnings}")
    return True


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--raw-source", default=str(PATHS.raw.tracklist_1001_set_lists))
    parser.add_argument("--skip-clean", action="store_true", help="reuse the latest silver run")
    parser.add_argument("--fresh-communities", action="store_true")
    parser.add_argument("--relayout", action="store_true")
    parser.add_argument("--target", choices=["local", "s3"], default="local")
    parser.add_argument(
        "--pull-state",
        action="store_true",
        help="start from the live graph's layout state (always on with --target s3)",
    )
    parser.add_argument("--no-publish", action="store_true", help="stop after the export")
    args = parser.parse_args(argv)
    target = ["--target", args.target]

    if not args.skip_clean and not clean_step(args.raw_source):
        return 1
    if (args.pull_state or args.target == "s3") and publish_graph.main([*target, "pull-state"]):
        return 1
    flags = [f for f, on in [("--fresh-communities", args.fresh_communities),
                             ("--relayout", args.relayout)] if on]  # fmt: skip
    if export_web_graph.main(flags):
        return 1
    if args.no_publish:
        return 0
    if publish_graph.main([*target, "publish"]):
        return 1
    if args.target == "local":
        print("Next: cd web; npm run data:sync; npm run dev -- --mode published")
    return 0


if __name__ == "__main__":
    sys.exit(main())
