import argparse
import json
import logging

from propmatch.common.logging import setup_logging
from propmatch.ingest.crawler import SOURCES, crawl_source
from propmatch.ingest.queue import consume_to_raw
from propmatch.silver.writer import build_silver_from_raw
from propmatch.er.gold_writer import build_gold_from_silver


logger = logging.getLogger("propmatch.pipeline")


def run_raw(source: str, max_pages: int, resume: bool, use_queue: bool = True) -> dict:
    targets = list(SOURCES) if source == "all" else [source]
    crawl_results = [crawl_source(src, max_pages=max_pages, resume=resume, use_queue=use_queue) for src in targets]
    out: dict = {"crawlers": crawl_results}
    if use_queue:
        out["queue_sink"] = consume_to_raw()
    
    return out


def main() -> None:
    setup_logging()
    parser = argparse.ArgumentParser(description="propmatch-engine Lakehouse pipeline")
    parser.add_argument("--stage", choices=["raw", "silver", "gold", "full"], default="full")
    parser.add_argument("--source", choices=["all", *SOURCES.keys()], default="all")
    parser.add_argument("--max-pages", type=int, default=3)
    parser.add_argument("--no-resume", action="store_true")
    parser.add_argument("--replay-from-raw", action="store_true", help="Tái tạo Silver từ Raw không cần crawl mạng")
    args = parser.parse_args()

    result: dict = {}
    if args.replay_from_raw:
        result["silver"] = build_silver_from_raw()
        result["gold"] = build_gold_from_silver()
    elif args.stage == "silver":
        result["silver"] = build_silver_from_raw()
    elif args.stage == "gold":
        result["gold"] = build_gold_from_silver()
    elif args.stage == "raw":
        result["raw"] = run_raw(args.source, args.max_pages, resume=not args.no_resume)
    else:  # full
        result["raw"] = run_raw(args.source, args.max_pages, resume=not args.no_resume)
        result["silver"] = build_silver_from_raw()
        result["gold"] = build_gold_from_silver()

    logger.info("Pipeline completed")
    print(json.dumps(result, indent=2, ensure_ascii=False))


if __name__ == "__main__":
    main()