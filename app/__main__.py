import argparse
import json
from app.pipeline import generate,run_local
def main():
    parser=argparse.ArgumentParser(description="Synthetic B2B lakehouse ETL")
    parser.add_argument("--rows",type=int,default=10000)
    parser.add_argument("--source",default="output/events.csv")
    parser.add_argument("--output",default="output/local")
    parser.add_argument("--engine",choices=["local","spark"],default="local")
    parser.add_argument("--existing",action="store_true",help="skip generation")
    args=parser.parse_args()
    if args.rows<1: parser.error("rows must be positive")
    if not args.existing: generate(args.source,args.rows)
    if args.engine=="spark":
        from app.spark_pipeline import run_spark
        run=run_spark
    else: run=run_local
    print(json.dumps(run(args.source,args.output),indent=2))
if __name__=="__main__": main()
