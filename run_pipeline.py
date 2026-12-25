"""Usage: python run_pipeline.py [--config config.json] [--batch batch_001] [--force] [--reset]"""
import argparse
import shutil
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent / "src"))

from quickcart.common import build_spark, load_config, log, setup_logging  # noqa: E402
from quickcart.pipeline import process_batch  # noqa: E402


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--config", default="config.json")
    ap.add_argument("--batch", action="append", help="batch id(s); default: all batches in the config")
    ap.add_argument("--force", action="store_true", help="replay a batch already marked as processed")
    ap.add_argument("--reset", action="store_true", help="delete the output folder first")
    args = ap.parse_args()

    cfg = load_config(args.config)
    if args.reset:
        shutil.rmtree(cfg["output_dir"], ignore_errors=True)
        shutil.rmtree(cfg["log_dir"], ignore_errors=True)
    setup_logging(cfg["log_dir"])
    spark = build_spark(cfg)
    try:
        for batch_id in args.batch or sorted(cfg["batches"]):
            process_batch(spark, cfg, batch_id, args.force)
    except Exception:
        log.exception("pipeline failed")
        return 1
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
