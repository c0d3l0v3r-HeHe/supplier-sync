"""Running one test on its own: python3 tests/batch_api/<Test>/<test>.py [--quick] [--keep] [--force]"""
import argparse
import time

from . import system as S
from .session import Session


def standalone(module, doc):
    a = argparse.ArgumentParser(description=doc.strip().splitlines()[0])
    a.add_argument("--quick", action="store_true", help="small sizes and short steps: checks it works and how long it takes")
    a.add_argument("--keep", action="store_true", help="do not restore the system afterwards (to look at TBO's data)")
    a.add_argument("--force", action="store_true", help="reset even if reviews have been decided in TBO's database")
    args = a.parse_args()
    plan = module.QUICK if args.quick else module.FULL
    t = time.time()
    S.log(f"=== {module.NAME}{' (quick)' if args.quick else ''}: {plan}")
    sess = Session(force=args.force).setup(module.FIRST_WORKERS(plan))
    try:
        data = module.run(sess, plan, args.quick)
        module.plot(data, module.HERE)
    finally:
        if not args.keep:
            S.restore()
    S.log(f"=== {module.NAME} done in {(time.time() - t) / 60:.1f} min")
