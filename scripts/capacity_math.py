#!/usr/bin/env python3
"""Aritmética de capacidade da POC (v9). Reproduz os números do plano.

Sem dependências externas.

Uso:
    python scripts/capacity_math.py                # resumo
    python scripts/capacity_math.py --scenario all # tabela de cenários
"""
from __future__ import annotations

import argparse
import os
import signal

PROD_BATCH_DAY = 10_000_000
PROD_ONLINE_DAY = 300_000
WINDOW_HOURS = 4
TARGETS = (700, 750, 1000)

SCENARIOS = {
    "smoke": (9_700, 300),
    "principal": (97_000, 3_000),
    "confirmacao": (291_000, 9_000),
    "stress": (90_000, 10_000),
}


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--scenario", default=None, choices=[*SCENARIOS, "all"])
    args = ap.parse_args()

    total = PROD_BATCH_DAY + PROD_ONLINE_DAY
    pct_batch = PROD_BATCH_DAY / total * 100
    pct_online = PROD_ONLINE_DAY / total * 100
    batch_per_s = PROD_BATCH_DAY / (WINDOW_HOURS * 3600)
    total_per_s = batch_per_s / (pct_batch / 100)
    total_per_s_97 = batch_per_s / 0.97  # mix 97/3 exato, como no plano

    print("== produção ==")
    print(f"10M batch + 300k online/dia = {pct_batch:.2f}% batch / {pct_online:.2f}% online")
    print(f"janela de {WINDOW_HOURS}h: batch {batch_per_s:.2f}/s")
    print(f"com mix 97/3 exato: {total_per_s_97:.2f} eventos/s totais (plano arredonda para {round(total_per_s_97)})")
    print(f"com o mix real 97,09/2,91: {total_per_s:.2f} eventos/s totais")
    print(f"média diária: {(total / 86400):.2f} eventos/s | online {(PROD_ONLINE_DAY / 86400):.1f}/s")

    print("\n== patamares ==")
    for t in TARGETS:
        b = t * (pct_batch / 100)
        print(f"{t:>5}/s totais -> batch {b:>7.2f}/s | 100k em {100_000 / t:>6.1f}s | 300k em {300_000 / t:>6.1f}s")

    print("\n== janela de 4h por vazão total ==")
    for t in TARGETS:
        capacity_day = t * WINDOW_HOURS * 3600
        print(f"{t:>5}/s -> {capacity_day:,.0f} eventos na janela (alvo {(total):,.0f})")

    if args.scenario:
        names = SCENARIOS if args.scenario == "all" else {args.scenario: SCENARIOS[args.scenario]}
        print("\n== cenários ==")
        for name, (batch, online) in names.items():
            tot = batch + online
            print(f"{name:12} batch {batch:>7,} online {online:>6,} total {tot:>7,} "
                  f"({batch / tot * 100:.1f}/{online / tot * 100:.1f})")
            for t in TARGETS:
                print(f"{'':12} a {t:>4}/s -> {tot / t:>6.1f}s")
            if online:
                for window in (100, 300):
                    if window:
                        print(f"{'':12} online em {window}s -> {online / window:.1f}/s")
    return 0


if __name__ == "__main__":
    # não estourar traceback quando a saída for canalizada para head/tail
    signal.signal(signal.SIGPIPE, signal.SIG_DFL)
    try:
        raise SystemExit(main())
    except BrokenPipeError:
        os._exit(0)
