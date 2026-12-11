from pathlib import Path


def test_reviewed_fno_eligible_symbols_match_november_2026_nse_changes():
    path = Path(__file__).parents[2] / "config" / "fno_eligible_symbols.txt"
    symbols = {
        line.strip().upper()
        for line in path.read_text(encoding="utf-8").splitlines()
        if line.strip() and not line.lstrip().startswith("#")
    }

    assert len(symbols) == 218
    assert {"ACUTAAS", "APARINDS"}.issubset(symbols)
    assert not {"IEX", "IREDA"}.intersection(symbols)
