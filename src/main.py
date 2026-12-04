"""Analytics pipeline: raw tracklists -> clean -> genres -> graph -> Graphistry.

Scraping is NOT run here. The scrapers in ``src/data_crawlers`` are separate jobs (later, scheduled
AWS jobs) that publish raw set lists; this pipeline only reads them via ``load_raw_tracklists``.

    uv run python -m src.main                                  # local data/raw/ file
    uv run python -m src.main --raw-source s3://bucket/key.csv # any pandas-readable URI
"""

import argparse
import logging

import graphistry

from src.clean_br_data import clean_data
from src.genre_download_script import discogs_functional_flow, spotify_functional_flow
from src.network_analytics import assign_communities, create_edglist, register_graphistry
from src.silver import write_silver_run
from src.silver_quality import format_failures
from src.utils.data_loading import PATHS, load_raw_tracklists

logger = logging.getLogger(__name__)
logging.basicConfig(
    filename="main.log",
    level=logging.WARNING,
    format="%(asctime)s - %(levelname)s - %(message)s",
    filemode="w",
)

# Reading for community detection
# https://arxiv.org/html/2309.11798v4; https://www.nature.com/articles/s41598-019-41695-z;


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Run the analytics pipeline on scraped set lists.")
    parser.add_argument(
        "--raw-source",
        default=PATHS.raw.tracklist_1001_set_lists,
        help="Path or URI of scraped set lists (default: PATHS.raw.tracklist_1001_set_lists)",
    )
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    register_graphistry()

    raw_df = load_raw_tracklists(args.raw_source)
    logger.info(f"Loaded raw tracklists: {raw_df.shape}")
    df = clean_data(raw_df, save_visualisation=True)
    # Versioned silver snapshot (input to src.export_web_graph); legacy parquet still written.
    silver_run, written = write_silver_run(df, inputs=[args.raw_source])
    print(f"Silver run={silver_run.run_id} ({'written' if written else 'unchanged, reused'})")
    if warnings := format_failures(silver_run.manifest.get("quality", {}).get("checks", [])):
        print(f"Silver quality warnings:\n{warnings}")

    # number of missing genres - whether it is worth getting these from the beatport API
    print(df.isnull().sum())

    # Genre Data
    df = discogs_functional_flow(df=df)
    df = spotify_functional_flow(df=df)

    # Graph Analytics
    df_of_edges, df_of_nodes = create_edglist(df=df)
    df_of_edges, df_of_nodes = assign_communities(df_of_edges, df_of_nodes)

    # TODO - Natural language processing of genres for each community

    colour_pallete = ["black", "#fdae6b", "#fee6ce"]
    # Graph analytics with graphistry
    g = (
        graphistry.edges(df_of_edges, "Source", "Target")
        .nodes(df_of_nodes, "Node")
        .encode_point_color("LouvainCommunity", palette=colour_pallete, as_continuous=True)
        .encode_edge_color("LouvainCommunity", palette=colour_pallete, as_continuous=True)
        .encode_point_icon("LouvainCommunity")
        .scene_settings(
            menu=False,
            info=False,
            show_arrows=False,
            point_size=0.7,
            edge_curvature=0.0,
            edge_opacity=0.5,
            point_opacity=0.9,
        )
        .addStyle(bg={"color": "white"})
    )

    url = g.plot()
    print(url)
